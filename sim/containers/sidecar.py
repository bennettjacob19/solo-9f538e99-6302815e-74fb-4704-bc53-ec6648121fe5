#!/usr/bin/env python3
"""常驻 init 边车（模拟 Kubernetes 原生边车：init container + restartPolicy: Always）。

这是一个真实的本地长驻子进程：
- 在 127.0.0.1:<port> 上提供 HTTP 健康/启动探针端点；
- 启动后经过 --ready-delay 秒进入 ready 状态（此前 /healthz 返回 503）；
- 每个 /healthz 请求会先 sleep --probe-delay 秒，模拟慢探针响应，
  从而让“在途探针”真实地占用并发槽位、并能跨越边车重启；
- 收到 SIGTERM 时进入优雅退出：先等待在途探针处理完（drain），再关闭监听，
  这样旧代次的慢探针可以在重启动作之后才把（成功）结果返回给编排器。

仅使用标准库，便于在 Docker 镜像与本机直接运行。
"""

import argparse
import json
import os
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class SidecarState:
    def __init__(self, args):
        self.args = args
        self.started_mono = time.monotonic()
        self.active_requests = 0
        self.cond = threading.Condition()
        self.shutting_down = False

    def age(self):
        return time.monotonic() - self.started_mono

    def is_ready(self):
        return self.age() >= self.args.ready_delay

    def begin_request(self):
        with self.cond:
            self.active_requests += 1

    def end_request(self):
        with self.cond:
            self.active_requests -= 1
            self.cond.notify_all()

    def drain(self, timeout):
        deadline = time.monotonic() + timeout
        with self.cond:
            while self.active_requests > 0 and time.monotonic() < deadline:
                self.cond.wait(timeout=0.2)
        return self.active_requests


def make_handler(state: SidecarState):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *params):  # 静默默认访问日志，用自定义日志
            pass

        def _send_json(self, status, payload):
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except BrokenPipeError:
                pass

        def do_GET(self):
            path = self.path.split("?", 1)[0]

            # /info 是即时端点：只用于编排器确认进程已监听端口，不受探针慢延迟影响。
            if path in ("/", "/info"):
                payload = {
                    "role": "native-sidecar",
                    "group": state.args.group,
                    "generation": state.args.generation,
                    "instance_id": state.args.instance_id,
                    "ready": state.is_ready(),
                    "status": "ready" if state.is_ready() else "starting",
                    "uptime": round(state.age(), 3),
                    "pid": os.getpid(),
                }
                self._send_json(200, payload)
                return

            if path != "/healthz":
                self._send_json(404, {"error": "not found"})
                return

            state.begin_request()
            t0 = time.monotonic()
            try:
                # 模拟慢启动探针：响应延迟期间探针调用真实地挂在 HTTP 请求上。
                if state.args.probe_delay > 0:
                    time.sleep(state.args.probe_delay)
                ready = state.is_ready()
                payload = {
                    "role": "native-sidecar",
                    "group": state.args.group,
                    "generation": state.args.generation,
                    "instance_id": state.args.instance_id,
                    "ready": ready,
                    "status": "ready" if ready else "starting",
                    "uptime": round(state.age(), 3),
                    "probe_delay": state.args.probe_delay,
                    "server_pid": os.getpid(),
                }
                elapsed = time.monotonic() - t0
                print(
                    f"[sidecar {state.args.group} gen{state.args.generation} "
                    f"{state.args.instance_id}] GET {path} -> "
                    f"{200 if ready else 503} (handler {elapsed:.2f}s, "
                    f"active={state.active_requests})",
                    flush=True,
                )
                self._send_json(200 if ready else 503, payload)
            except Exception as exc:  # noqa: BLE001 - 演练脚本需要把异常回传
                print(
                    f"[sidecar {state.args.group} gen{state.args.generation}] "
                    f"handler error: {exc!r}",
                    flush=True,
                )
                try:
                    self._send_json(500, {"error": repr(exc)})
                except Exception:
                    pass
            finally:
                state.end_request()

    return Handler


def main():
    parser = argparse.ArgumentParser(description="Drill native sidecar subprocess")
    parser.add_argument("--group", required=True, choices=["A", "B"])
    parser.add_argument("--generation", type=int, required=True)
    parser.add_argument("--instance-id", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--ready-delay", type=float, default=0.8)
    parser.add_argument("--probe-delay", type=float, default=0.6)
    args = parser.parse_args()

    state = SidecarState(args)
    httpd = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(state))
    httpd.allow_reuse_address = True
    httpd.daemon_threads = True

    server_thread = threading.Thread(target=httpd.serve_forever, name="sidecar-http", daemon=True)
    server_thread.start()

    stop_event = threading.Event()

    def handle_signal(signum, frame):  # noqa: ARG001
        if state.shutting_down:
            return
        state.shutting_down = True
        print(
            f"[sidecar {args.group} gen{args.generation} {args.instance_id}] "
            f"received signal {signum}, draining in-flight probes ...",
            flush=True,
        )
        stop_event.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    print(
        f"[sidecar {args.group} gen{args.generation} {args.instance_id}] "
        f"native sidecar starting pid={os.getpid()} port={args.port} "
        f"ready_delay={args.ready_delay}s probe_delay={args.probe_delay}s",
        flush=True,
    )
    print(
        f"[sidecar {args.group} gen{args.generation} {args.instance_id}] "
        f"HTTP listening on http://127.0.0.1:{args.port}/healthz",
        flush=True,
    )

    stop_event.wait()

    # 优雅退出：等在途慢探针把结果返回给编排器（迟到结果正是在这里产生）。
    drain_timeout = max(args.probe_delay + 4.0, 6.0)
    remaining = state.drain(drain_timeout)
    if remaining:
        print(
            f"[sidecar {args.group} gen{args.generation}] drain timeout, "
            f"{remaining} request(s) still active, closing anyway",
            flush=True,
        )
    try:
        httpd.shutdown()
        httpd.server_close()
    except Exception as exc:  # noqa: BLE001
        print(f"[sidecar {args.group}] shutdown error: {exc!r}", flush=True)
    print(
        f"[sidecar {args.group} gen{args.generation} {args.instance_id}] "
        f"exited cleanly (age={state.age():.2f}s)",
        flush=True,
    )
    sys.exit(0)


if __name__ == "__main__":
    main()
