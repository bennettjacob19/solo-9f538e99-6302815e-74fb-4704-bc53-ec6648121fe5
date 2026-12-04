"""Kubernetes 原生边车放行时序演练引擎（纯标准库，可被 Flask 与自测脚本共用）。

模型说明
--------
* 每个 Pod 组（A/B）对应三个**真实本地子进程**：
  - ``sidecar.py``  常驻 init 边车（长驻 HTTP 探针端点，可重启、可慢响应、可优雅排空）；
  - ``init_job.py`` 普通 init 容器（跑完工作后退出 0）；
  - ``main_app.py`` 主进程（init 成功后启动，常驻心跳）。
* 编排器在这里扮演 kubelet / 发布闸门的角色，实现题目要求的时序规则：
  1. 边车当前实例（generation + instance_id 标识）的启动探针被接受后，才允许启动普通 init；
  2. 边车重启使 generation +1，旧实例在途/迟到的探针结果一律按代次隔离丢弃；
  3. 普通 init 成功退出后才启动主进程；init 成功是锁存状态，边车重启不会重跑 init；
  4. 两组共用一个可动态调整上限的 :class:`ProbePool`：探针执行期间（含等待慢响应）
     持有槽位；池满时新探针在池外排队，空位出现后排队组继续探测。

探针检查本身是对边车真实 HTTP 端点的调用；“慢探针/迟到返回”由边车端真实的响应延迟
和优雅排空产生，而不是在引擎里伪造结果。
"""

from __future__ import annotations

import itertools
import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
CONTAINER_DIR = Path(__file__).resolve().parent / "containers"

GROUP_IDS = ("A", "B")
GROUP_LABELS = {"A": "A 组（Pod-A）", "B": "B 组（Pod-B）"}
DEFAULT_PORTS = {"A": 18081, "B": 18082}


# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #


@dataclass
class DrillConfig:
    probe_concurrency: int = 2          # 两组共享的并发探针上限
    probe_interval: float = 0.6          # 同一代次两次探针派发之间的间隔（秒）
    probe_latency: float = 0.6          # 边车 /healthz 响应延迟（秒），即探针在途时长
    sidecar_ready_delay: float = 0.8    # 新边车实例启动后多久进入 ready（秒）
    init_duration: float = 0.8           # 普通 init 的工作时长（秒）

    def __post_init__(self) -> None:
        self.clamp()

    def clamp(self) -> "DrillConfig":
        self.probe_concurrency = int(min(8, max(1, self.probe_concurrency)))
        self.probe_interval = float(min(10.0, max(0.05, self.probe_interval)))
        self.probe_latency = float(min(15.0, max(0.0, self.probe_latency)))
        self.sidecar_ready_delay = float(min(10.0, max(0.0, self.sidecar_ready_delay)))
        self.init_duration = float(min(20.0, max(0.05, self.init_duration)))
        return self

    def to_dict(self) -> dict[str, Any]:
        return {
            "probe_concurrency": self.probe_concurrency,
            "probe_interval": self.probe_interval,
            "probe_latency": self.probe_latency,
            "sidecar_ready_delay": self.sidecar_ready_delay,
            "init_duration": self.init_duration,
        }

    @classmethod
    def from_patch(cls, patch: dict[str, Any], current: "DrillConfig") -> "DrillConfig":
        values = current.to_dict()
        for key in values:
            if key in patch and patch[key] is not None:
                values[key] = patch[key]
        cfg = cls(**values)
        cfg.clamp()
        return cfg


# --------------------------------------------------------------------------- #
# 共享探针并发池
# --------------------------------------------------------------------------- #


class ProbePool:
    """固定上限、可运行时改上限的并发槽位池。

    - 已获取槽位的探针（``active``）在整个 HTTP 探测期间占位，包括等待慢响应；
    - 阻塞在 :meth:`acquire` 的探针计入 ``waiting``，但不占位；
    - :meth:`set_limit` 立即生效并唤醒所有排队者。
    """

    def __init__(self, limit: int):
        self._cond = threading.Condition()
        self._limit = max(1, int(limit))
        self._active: set[object] = set()
        self._waiting = 0

    def set_limit(self, limit: int) -> None:
        with self._cond:
            self._limit = max(1, int(limit))
            self._cond.notify_all()

    def acquire(self) -> object:
        token = object()
        with self._cond:
            self._waiting += 1
            try:
                while len(self._active) >= self._limit:
                    self._cond.wait()
                self._active.add(token)
            finally:
                self._waiting -= 1
        return token

    def release(self, token: object) -> None:
        with self._cond:
            self._active.discard(token)
            self._cond.notify_all()

    def reset(self) -> None:
        with self._cond:
            self._active.clear()
            self._waiting = 0
            self._cond.notify_all()

    def snapshot(self) -> dict[str, int]:
        with self._cond:
            active = len(self._active)
            return {
                "limit": self._limit,
                "active": active,
                "waiting": self._waiting,
                "free": max(0, self._limit - active),
            }


# --------------------------------------------------------------------------- #
# 运行时对象
# --------------------------------------------------------------------------- #


@dataclass
class SidecarHandle:
    group: str
    generation: int
    instance_id: str
    port: int
    started_mono: float
    ready_delay: float
    probe_delay: float
    phase: str = "starting"               # starting | up | stopping | stopped
    proc: subprocess.Popen | None = None
    pid: int | None = None
    logs: deque[str] = field(default_factory=lambda: deque(maxlen=200))
    exit_code: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "group": self.group,
            "generation": self.generation,
            "instance_id": self.instance_id,
            "port": self.port,
            "phase": self.phase,
            "pid": self.pid,
            "ready_delay": self.ready_delay,
            "probe_delay": self.probe_delay,
            "exit_code": self.exit_code,
            "logs": list(self.logs)[-40:],
        }


class GroupRuntime:
    def __init__(self, gid: str, port: int):
        self.gid = gid
        self.label = GROUP_LABELS[gid]
        self.port = port
        self.lock = threading.RLock()

        self.started = False
        self.t0_mono: float | None = None
        self.phase = "idle"                # idle | sidecar_starting | waiting_probe |
                                           # init_running | main_running | error
        self.restart_in_progress = False
        self.restart_count = 0

        self.sidecar: SidecarHandle | None = None
        self.gate_event = threading.Event()
        self.gate_open = False
        self.gate_epoch = 0
        self.gate_probe_seq: int | None = None
        self.gate_opened_mono: float | None = None

        # 普通 init（锁存：成功后不会因边车重启而再跑）
        self.init_status = "pending"       # pending | running | succeeded | failed
        self.init_proc: subprocess.Popen | None = None
        self.init_pid: int | None = None
        self.init_pid_history: list[int] = []
        self.init_run_count = 0
        self.init_started_mono: float | None = None
        self.init_finished_mono: float | None = None
        self.init_duration_actual: float | None = None
        self.init_logs: deque[str] = deque(maxlen=200)

        # 主进程
        self.main_status = "pending"       # pending | running | exited
        self.main_proc: subprocess.Popen | None = None
        self.main_pid: int | None = None
        self.main_started_mono: float | None = None
        self.main_logs: deque[str] = deque(maxlen=200)

        # 指标与探针记录
        self.wait_to_init_seconds: float | None = None
        self.probes: deque[dict[str, Any]] = deque(maxlen=80)
        self.stats = {
            "dispatched": 0,
            "completed": 0,
            "success": 0,
            "failed": 0,
            "stale": 0,
            "in_flight": 0,
        }
        self._probe_seq = itertools.count(1)

    def elapsed(self, now: float) -> float | None:
        if self.t0_mono is None:
            return None
        return round(now - self.t0_mono, 2)


# --------------------------------------------------------------------------- #
# 引擎
# --------------------------------------------------------------------------- #


class DrillEngine:
    def __init__(self, config: DrillConfig | None = None):
        self.boot_mono = time.monotonic()
        self.config = config or DrillConfig()
        self.pool = ProbePool(self.config.probe_concurrency)
        self.groups: dict[str, GroupRuntime] = {
            gid: GroupRuntime(gid, DEFAULT_PORTS[gid]) for gid in GROUP_IDS
        }
        self.events: deque[dict[str, Any]] = deque(maxlen=1200)
        self._event_ids = itertools.count(1)
        self._events_lock = threading.Lock()

        self.session = 0
        self._proc_lock = threading.Lock()
        self._procs: set[subprocess.Popen] = set()
        self._global_lock = threading.RLock()

        self.emit(
            "system.boot",
            "演练引擎已就绪：两组 Pod 各含常驻 init 边车、普通 init、主进程；"
            "可先设置共享并发探针上限与时序参数，再开始演练。",
            level="info",
        )

    # ------------------------------------------------------------------ events
    def emit(
        self,
        event_type: str,
        message: str,
        group: str | None = None,
        level: str = "info",
        **data: Any,
    ) -> dict[str, Any]:
        with self._events_lock:
            event = {
                "id": next(self._event_ids),
                "t": round(time.monotonic() - self.boot_mono, 3),
                "wall": time.strftime("%H:%M:%S"),
                "type": event_type,
                "level": level,
                "group": group,
                "message": message,
                "data": data,
            }
            self.events.append(event)
            return event

    # ------------------------------------------------------------------ config
    def update_config(self, patch: dict[str, Any]) -> dict[str, Any]:
        with self._global_lock:
            old_limit = self.config.probe_concurrency
            self.config = DrillConfig.from_patch(patch or {}, self.config)
            self.pool.set_limit(self.config.probe_concurrency)
            self.emit(
                "config.updated",
                f"参数已更新：并发探针上限 {old_limit} → {self.config.probe_concurrency}"
                f"（立即生效）；探针间隔 {self.config.probe_interval}s、探针延迟 "
                f"{self.config.probe_latency}s、边车就绪 {self.config.sidecar_ready_delay}s、"
                f"init 耗时 {self.config.init_duration}s（对新探针/新边车代次生效）。",
                level="success",
                config=self.config.to_dict(),
            )
            return self.config.to_dict()

    # ----------------------------------------------------------------- process
    def _register(self, proc: subprocess.Popen) -> None:
        with self._proc_lock:
            self._procs.add(proc)

    def _unregister(self, proc: subprocess.Popen) -> None:
        with self._proc_lock:
            self._procs.discard(proc)

    def _spawn_process(
        self,
        script: str,
        args: list[str],
        log_ring: deque[str],
    ) -> subprocess.Popen:
        cmd = [sys.executable, str(CONTAINER_DIR / script), *args]
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            cwd=str(ROOT_DIR),
            start_new_session=True,  # 每个子进程独立进程组，便于整组回收
            text=True,
            bufsize=1,
            encoding="utf-8",
            errors="replace",
        )
        self._register(proc)
        threading.Thread(
            target=self._pump_output, args=(proc, log_ring), daemon=True, name=f"log-{script}"
        ).start()
        return proc

    @staticmethod
    def _pump_output(proc: subprocess.Popen, ring: deque[str]) -> None:
        try:
            assert proc.stdout is not None
            for line in proc.stdout:
                ring.append(line.rstrip("\n"))
        except (ValueError, OSError):
            pass
        finally:
            try:
                proc.stdout.close()
            except Exception:  # noqa: BLE001
                pass

    @staticmethod
    def _kill_process_group(proc: subprocess.Popen | None, grace: float = 2.0) -> int | None:
        if proc is None or proc.poll() is not None:
            return proc.returncode if proc is not None else None
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            try:
                proc.terminate()
            except Exception:  # noqa: BLE001
                pass
        try:
            proc.wait(timeout=grace)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                try:
                    proc.kill()
                except Exception:  # noqa: BLE001
                    pass
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                pass
        return proc.returncode

    def _kill_all_processes(self) -> None:
        with self._proc_lock:
            procs = list(self._procs)
        for proc in procs:
            self._kill_process_group(proc, grace=1.5)
        with self._proc_lock:
            self._procs.clear()

    def shutdown_all(self) -> None:
        """进程退出时的兜底清理（Flask 信号处理 / atexit 调用）。"""
        self.session += 1
        self._kill_all_processes()

    # ------------------------------------------------------------- sidecar I/O
    def _http_probe(self, h: SidecarHandle) -> dict[str, Any]:
        url = f"http://127.0.0.1:{h.port}/healthz"
        timeout = max(4.0, h.probe_delay + 3.0)
        try:
            with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310
                raw = resp.read().decode("utf-8", errors="replace")
                status = resp.status
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
            status = exc.code
        except Exception as exc:  # noqa: BLE001 - 探针需要把连接错误作为结果记录
            return {
                "http_status": None,
                "http_ok": False,
                "observed_instance": None,
                "observed_ready": None,
                "error": f"{type(exc).__name__}: {exc}",
            }

        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {}
        return {
            "http_status": status,
            "http_ok": status == 200,
            "observed_instance": payload.get("instance_id"),
            "observed_ready": bool(payload.get("ready")),
            "observed_generation": payload.get("generation"),
            "error": None,
        }

    def _wait_http_up(self, port: int, timeout: float = 6.0) -> bool:
        # 用即时端点 /info 判断监听是否就绪；/healthz 带慢延迟，不能用于启动等待。
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(  # noqa: S310
                    f"http://127.0.0.1:{port}/info", timeout=0.6
                ) as resp:
                    resp.read(64)
                return True
            except urllib.error.HTTPError:
                # 能拿到 HTTP 响应（哪怕 4xx/5xx）就说明监听已就绪。
                return True
            except Exception:  # noqa: BLE001
                time.sleep(0.1)
        return False

    def _spawn_sidecar(self, g: GroupRuntime, handle: SidecarHandle) -> SidecarHandle:
        args = [
            "--group", g.gid,
            "--generation", str(handle.generation),
            "--instance-id", handle.instance_id,
            "--port", str(handle.port),
            "--ready-delay", str(handle.ready_delay),
            "--probe-delay", str(handle.probe_delay),
        ]
        proc = self._spawn_process("sidecar.py", args, handle.logs)
        handle.proc = proc
        handle.pid = proc.pid
        self.emit(
            "sidecar.spawn",
            f"组 {g.gid} 启动边车实例 gen{handle.generation} "
            f"instance={handle.instance_id} pid={proc.pid} port={handle.port} "
            f"（就绪延迟 {handle.ready_delay}s，探针慢响应 {handle.probe_delay}s）",
            group=g.gid,
            generation=handle.generation,
            instance_id=handle.instance_id,
            pid=proc.pid,
            port=handle.port,
        )
        if not self._wait_http_up(handle.port, timeout=8.0):
            handle.phase = "error"
            self.emit(
                "sidecar.boot-timeout",
                f"组 {g.gid} 边车 gen{handle.generation} 在 8s 内未监听端口 {handle.port}",
                group=g.gid,
                level="error",
            )
            raise RuntimeError(f"sidecar {g.gid} gen{handle.generation} failed to listen")
        handle.phase = "up"
        self.emit(
            "sidecar.up",
            f"组 {g.gid} 边车 gen{handle.generation} 已监听，启动探针循环即将开始",
            group=g.gid,
            generation=handle.generation,
            instance_id=handle.instance_id,
            pid=handle.pid,
        )
        return handle

    # -------------------------------------------------------------- start flow
    def start_group(self, gid: str) -> tuple[bool, str]:
        g = self.groups[gid]
        with g.lock:
            if g.started:
                return False, f"组 {gid} 已经在演练中"
            g.started = True
            g.t0_mono = time.monotonic()
            g.phase = "sidecar_starting"
            generation = 1
            handle = SidecarHandle(
                group=gid,
                generation=generation,
                instance_id=uuid.uuid4().hex[:8],
                port=g.port,
                started_mono=time.monotonic(),
                ready_delay=self.config.sidecar_ready_delay,
                probe_delay=self.config.probe_latency,
            )
            try:
                self._spawn_sidecar(g, handle)
            except Exception as exc:  # noqa: BLE001
                g.phase = "error"
                g.started = False
                return False, f"边车启动失败: {exc}"
            g.sidecar = handle
            g.phase = "waiting_probe"
            session = self.session

        self.emit(
            "group.start",
            f"Pod 组 {gid} 开始演练：先启动常驻 init 边车（gen1），"
            f"当前代次启动探针通过前，普通 init 保持等待。",
            group=gid,
        )
        threading.Thread(
            target=self._probe_loop, args=(g, handle, session), daemon=True,
            name=f"probe-loop-{gid}-gen1",
        ).start()
        threading.Thread(
            target=self._progress_worker, args=(g, session), daemon=True,
            name=f"progress-{gid}",
        ).start()
        return True, f"组 {gid} 已启动"

    def start_all(self) -> list[str]:
        started: list[str] = []
        for gid in GROUP_IDS:
            ok, _msg = self.start_group(gid)
            if ok:
                started.append(gid)
        if started:
            self.emit(
                "drill.start",
                f"演练开始：{len(started)} 组 Pod（{', '.join(started)}）并行演练；"
                f"两组共享并发探针上限 {self.config.probe_concurrency}。",
                level="success",
                groups=started,
                config=self.config.to_dict(),
            )
        return started

    # ------------------------------------------------------------- probe loop
    def _probe_loop(self, g: GroupRuntime, handle: SidecarHandle, session: int) -> None:
        while self.session == session:
            # 代次已被重启取代，或本代次闸门已开 → 退出循环。
            with g.lock:
                current = g.sidecar
                superseded = current is None or current.generation != handle.generation
                gate_done = g.gate_open and g.gate_epoch == handle.generation
            if superseded:
                self.emit(
                    "probe.loop-exit",
                    f"组 {g.gid} 边车 gen{handle.generation} 的探针循环因代次过期退出"
                    f"（在途探针返回后仍会被栅栏丢弃）。",
                    group=g.gid,
                    generation=handle.generation,
                )
                return
            if gate_done:
                return

            seq = next(g._probe_seq)
            probe: dict[str, Any] = {
                "seq": seq,
                "epoch": handle.generation,
                "instance_id": handle.instance_id,
                "dispatched_mono": time.monotonic(),
                "queued_at": time.monotonic(),
                "slot_at": None,
                "finished_at": None,
                "queue_ms": None,
                "run_ms": None,
                "http_status": None,
                "http_ok": False,
                "observed_instance": None,
                "observed_ready": None,
                "error": None,
                "verdict": None,  # accepted | failed | stale
            }
            g.probes.append(probe)
            with g.lock:
                g.stats["dispatched"] += 1
            self.emit(
                "probe.dispatch",
                f"组 {g.gid} 边车 gen{handle.generation}（{handle.instance_id}）"
                f"派发第 {seq} 次启动探针。",
                group=g.gid,
                seq=seq,
                epoch=handle.generation,
            )

            token = self.pool.acquire()
            with g.lock:
                g.stats["in_flight"] += 1
            try:
                probe["slot_at"] = time.monotonic()
                probe["queue_ms"] = round((probe["slot_at"] - probe["queued_at"]) * 1000, 1)
                pool_snap = self.pool.snapshot()
                self.emit(
                    "probe.slot",
                    f"组 {g.gid} 探针#{seq}（gen{handle.generation}）获得并发槽位 "
                    f"{pool_snap['active']}/{pool_snap['limit']}"
                    f"（排队 {pool_snap['waiting']}），开始真实 HTTP 探测。",
                    group=g.gid,
                    seq=seq,
                    epoch=handle.generation,
                    queue_ms=probe["queue_ms"],
                    pool=pool_snap,
                )

                result = self._http_probe(handle)
                probe["finished_at"] = time.monotonic()
                probe["run_ms"] = round((probe["finished_at"] - probe["slot_at"]) * 1000, 1)
                probe.update(result)
                self._apply_probe_result(g, handle, probe)
            except Exception as exc:  # noqa: BLE001 - 探针线程不能因异常死掉
                probe["finished_at"] = time.monotonic()
                probe["error"] = f"{type(exc).__name__}: {exc}"
                self.emit(
                    "probe.error",
                    f"组 {g.gid} 探针#{seq} 执行异常: {exc!r}",
                    group=g.gid,
                    level="error",
                    seq=seq,
                )
                self._apply_probe_result(g, handle, probe)
            finally:
                with g.lock:
                    g.stats["in_flight"] = max(0, g.stats["in_flight"] - 1)
                self.pool.release(token)

            # 探针间隔（可被重置打断：session 变化后下一轮退出）
            time.sleep(self.config.probe_interval)

    def _apply_probe_result(
        self, g: GroupRuntime, handle: SidecarHandle, probe: dict[str, Any]
    ) -> None:
        with g.lock:
            g.stats["completed"] += 1
            current_gen = g.sidecar.generation if g.sidecar else handle.generation
            stale = handle.generation != current_gen

            if stale:
                # 核心栅栏：旧实例的迟到结果（哪怕 HTTP 200 + ready=true）一律不放行。
                probe["verdict"] = "stale"
                g.stats["stale"] += 1
                raw = (
                    f"HTTP {probe.get('http_status')}"
                    + ("" if probe.get("http_status") is not None else f" {probe.get('error', '')}")
                )
                self.emit(
                    "probe.stale",
                    f"🛡 组 {g.gid} 旧边车 gen{handle.generation}（{handle.instance_id}）"
                    f"的迟到探针#{probe['seq']} 在重启之后才返回（{raw}，"
                    f"观测到实例={probe.get('observed_instance')}，ready={probe.get('observed_ready')}，"
                    f"耗时 {probe.get('run_ms')}ms）；其代次已过期（当前 gen{current_gen}），"
                    f"结果丢弃，闸门保持关闭。",
                    group=g.gid,
                    level="warn",
                    seq=probe["seq"],
                    old_epoch=handle.generation,
                    current_epoch=current_gen,
                    raw_ok=bool(probe.get("http_ok") and probe.get("observed_ready")),
                    run_ms=probe.get("run_ms"),
                )
                return

            if probe.get("http_ok") and probe.get("observed_ready"):
                probe["verdict"] = "accepted"
                g.stats["success"] += 1
                if not g.gate_open or g.gate_epoch != handle.generation:
                    g.gate_open = True
                    g.gate_epoch = handle.generation
                    g.gate_probe_seq = probe["seq"]
                    g.gate_opened_mono = time.monotonic()
                    g.gate_event.set()
                    self.emit(
                        "gate.open",
                        f"✅ 组 {g.gid} 当前边车 gen{handle.generation}（{handle.instance_id}）"
                        f"启动探针#{probe['seq']} 通过（耗时 {probe.get('run_ms')}ms），"
                        f"启动探针闸门放行 → 允许普通 init 启动。",
                        group=g.gid,
                        level="success",
                        seq=probe["seq"],
                        epoch=handle.generation,
                        gate_wait_ms=round(
                            (g.gate_opened_mono - (g.t0_mono or g.gate_opened_mono)) * 1000, 1
                        ),
                    )
            else:
                probe["verdict"] = "failed"
                g.stats["failed"] += 1
                self.emit(
                    "probe.failed",
                    f"组 {g.gid} 边车 gen{handle.generation} 探针#{probe['seq']} 未通过"
                    f"（HTTP {probe.get('http_status')}，ready={probe.get('observed_ready')}，"
                    f"error={probe.get('error')}），按周期继续探测。",
                    group=g.gid,
                    level="warn",
                    seq=probe["seq"],
                    epoch=handle.generation,
                )

    # ------------------------------------------------------- init -> main chain
    def _progress_worker(self, g: GroupRuntime, session: int) -> None:
        while self.session == session:
            if g.gate_event.wait(timeout=0.2):
                break
        if self.session != session:
            return
        self._run_init(g, session)

    def _run_init(self, g: GroupRuntime, session: int) -> None:
        with g.lock:
            if g.init_status != "pending":
                return
            g.init_status = "running"
            g.init_run_count += 1
            run_no = g.init_run_count
            g.init_started_mono = time.monotonic()
            if g.t0_mono is not None:
                g.wait_to_init_seconds = round(g.init_started_mono - g.t0_mono, 3)
            duration = self.config.init_duration
            args = ["--group", g.gid, "--run", str(run_no), "--duration", str(duration)]
            proc = self._spawn_process("init_job.py", args, g.init_logs)
            g.init_proc = proc
            g.init_pid = proc.pid
            g.init_pid_history.append(proc.pid)

        self.emit(
            "init.start",
            f"🚧 组 {g.gid} 普通 init 容器第 {run_no} 次启动 pid={proc.pid}，"
            f"计划工作 {duration}s；本组从演练开始到普通 init 启动等待 "
            f"{g.wait_to_init_seconds}s。",
            group=g.gid,
            run=run_no,
            pid=proc.pid,
            wait_to_init_seconds=g.wait_to_init_seconds,
        )

        rc = proc.wait()
        self._unregister(proc)
        with g.lock:
            g.init_proc = None
            g.init_finished_mono = time.monotonic()
            if g.init_started_mono is not None:
                g.init_duration_actual = round(
                    g.init_finished_mono - g.init_started_mono, 3
                )
            if rc == 0:
                g.init_status = "succeeded"
                g.phase = "main_starting"
            else:
                g.init_status = "failed"
                g.phase = "error"

        if rc != 0:
            self.emit(
                "init.failed",
                f"组 {g.gid} 普通 init 第 {run_no} 次异常退出 rc={rc}，主进程不会启动。",
                group=g.gid,
                level="error",
                run=run_no,
                rc=rc,
            )
            return

        self.emit(
            "init.succeeded",
            f"✔ 组 {g.gid} 普通 init 第 {run_no} 次成功退出（用时 "
            f"{g.init_duration_actual}s）→ 满足前置条件，启动主进程。",
            group=g.gid,
            level="success",
            run=run_no,
            duration=g.init_duration_actual,
        )
        if self.session != session:
            return
        self._run_main(g, session)

    def _run_main(self, g: GroupRuntime, session: int) -> None:
        with g.lock:
            if g.main_status == "running":
                return
            args = ["--group", g.gid, "--heartbeat", "2.0"]
            proc = self._spawn_process("main_app.py", args, g.main_logs)
            g.main_proc = proc
            g.main_pid = proc.pid
            g.main_status = "running"
            g.main_started_mono = time.monotonic()
            g.phase = "main_running"
            main_started_rel = (
                round(g.main_started_mono - g.t0_mono, 3) if g.t0_mono else None
            )
        self.emit(
            "main.start",
            f"▶ 组 {g.gid} 主进程启动 pid={proc.pid}（距组开始 {main_started_rel}s），"
            f"开始常驻心跳；边车后续重启不会重启该进程。",
            group=g.gid,
            level="success",
            pid=proc.pid,
            started_rel=main_started_rel,
        )
        threading.Thread(
            target=self._watch_main, args=(g, proc, session), daemon=True,
            name=f"watch-main-{g.gid}",
        ).start()

    def _watch_main(self, g: GroupRuntime, proc: subprocess.Popen, session: int) -> None:
        rc = proc.wait()
        self._unregister(proc)
        with g.lock:
            if g.main_proc is proc:
                g.main_proc = None
                g.main_status = "exited"
        if self.session == session:
            self.emit(
                "main.exited",
                f"组 {g.gid} 主进程 pid={proc.pid} 退出 rc={rc}",
                group=g.gid,
                level="warn" if rc else "info",
                rc=rc,
            )

    # ------------------------------------------------------------ sidecar restart
    def restart_sidecar(self, gid: str) -> tuple[bool, dict[str, Any] | str]:
        g = self.groups[gid]
        with g.lock:
            if not g.started:
                return False, f"组 {gid} 尚未开始演练"
            if g.restart_in_progress:
                return False, f"组 {gid} 边车正在重启中"
            old = g.sidecar
            if old is None or old.proc is None:
                return False, f"组 {gid} 边车进程不存在"

            g.restart_in_progress = True
            g.restart_count += 1
            new_generation = old.generation + 1
            new_handle = SidecarHandle(
                group=gid,
                generation=new_generation,
                instance_id=uuid.uuid4().hex[:8],
                port=old.port,
                started_mono=time.monotonic(),
                ready_delay=self.config.sidecar_ready_delay,
                probe_delay=self.config.probe_latency,
            )
            # 立即切换当前代次指针并关闭闸门：旧探针此刻起即为“过期代次”。
            g.sidecar = new_handle
            g.gate_open = False
            g.gate_epoch = 0
            g.gate_probe_seq = None
            g.gate_opened_mono = None
            session = self.session

        self.emit(
            "sidecar.restart.requested",
            f"🔄 网页请求重启组 {gid} 边车：gen{old.generation}/{old.instance_id} "
            f"→ gen{new_generation}/{new_handle.instance_id}。当前代次指针已切换，"
            f"旧实例在途探针（含等待慢响应者）继续占位并会在重启后返回，但其结果将被栅栏丢弃；"
            f"已完成的普通 init 与主进程不受影响。",
            group=gid,
            level="warn",
            old_generation=old.generation,
            new_generation=new_generation,
            old_instance=old.instance_id,
            new_instance=new_handle.instance_id,
        )
        threading.Thread(
            target=self._restart_worker,
            args=(gid, old, new_handle, session),
            daemon=True,
            name=f"restart-sidecar-{gid}",
        ).start()
        return True, {
            "group": gid,
            "old_generation": old.generation,
            "new_generation": new_generation,
            "new_instance_id": new_handle.instance_id,
        }

    def _restart_worker(
        self, gid: str, old: SidecarHandle, new: SidecarHandle, session: int
    ) -> None:
        g = self.groups[gid]
        try:
            # 1) 优雅停止旧边车：SIGTERM 后由边车 drain 在途慢探针。
            old.phase = "stopping"
            stop_timeout = max(10.0, old.probe_delay + 6.0)
            rc = self._kill_process_group(old.proc, grace=stop_timeout)
            old.exit_code = rc
            old.phase = "stopped"
            if old.proc is not None:
                self._unregister(old.proc)
            self.emit(
                "sidecar.old-exited",
                f"组 {gid} 旧边车 gen{old.generation}（{old.instance_id}）已停止 "
                f"rc={rc}；其在途探针若尚未返回，会在本线程/探针线程中完成并被记为迟到丢弃。",
                group=gid,
                old_generation=old.generation,
                exit_code=rc,
            )

            if self.session != session:
                return  # 期间执行了全局重置

            # 2) 拉起新代次边车（同一端口，旧进程已释放）。
            self._spawn_sidecar(g, new)
            if self.session != session:
                return

            with g.lock:
                g.restart_in_progress = False
                g.phase = "waiting_probe" if g.init_status == "pending" else g.phase
            self.emit(
                "sidecar.restarted",
                f"组 {gid} 新边车 gen{new.generation}（{new.instance_id}）已运行 "
                f"pid={new.pid}，新启动探针循环开始；共享池当前 "
                f"{self.pool.snapshot()['active']}/{self.pool.snapshot()['limit']}。",
                group=gid,
                level="success",
                generation=new.generation,
                instance_id=new.instance_id,
                pid=new.pid,
            )
            # 3) 新代次探针循环（即使 init 早已完成，也继续记录新实例探针次数）。
            self._probe_loop(g, new, session)
        except Exception as exc:  # noqa: BLE001
            with g.lock:
                g.restart_in_progress = False
            self.emit(
                "sidecar.restart.failed",
                f"组 {gid} 边车重启流程失败: {type(exc).__name__}: {exc}",
                group=gid,
                level="error",
            )

    # -------------------------------------------------------------------- reset
    def reset(self) -> None:
        with self._global_lock:
            self.session += 1
            self._kill_all_processes()
            self.pool.reset()
            # 重建组运行时（保留配置与事件历史，便于核对本次演练）。
            self.groups = {gid: GroupRuntime(gid, DEFAULT_PORTS[gid]) for gid in GROUP_IDS}
            self.emit(
                "system.reset",
                "演练已重置：所有子进程（边车/普通 init/主进程）已回收，"
                "各组状态与探针记录清空，并发池已复位；参数配置保留。",
                level="warn",
                config=self.config.to_dict(),
            )

    # ------------------------------------------------------- guided scenario API
    def run_late_probe_scenario(self, restart_delay: float = 1.6) -> dict[str, Any]:
        """一键编排“迟到探针 + 边车重启”：

        采用 cap=1 与较长探针延迟，先重置并启动两组；随后定时重启 A 组边车。
        旧 A 探针会在重启之后才以成功响应返回，用于验证代次栅栏与槽位占用。
        """
        preset = {
            "probe_concurrency": 1,
            "probe_interval": 0.5,
            "probe_latency": 3.2,
            "sidecar_ready_delay": 0.6,
            "init_duration": 0.6,
        }
        self.update_config(preset)
        self.reset()
        started = self.start_all()

        def _do_restart() -> None:
            ok, info = self.restart_sidecar("A")
            if ok:
                self.emit(
                    "scenario.auto-restart",
                    f"编排脚本在 {restart_delay}s 后自动重启 A 组边车，"
                    f"此时 A 的首次慢探针应仍在途（持有唯一槽位）。",
                    group="A",
                    data=info if isinstance(info, dict) else {},
                )
            else:
                self.emit("scenario.auto-restart-failed", f"自动重启 A 失败: {info}", level="error")

        timer = threading.Timer(restart_delay, _do_restart)
        timer.daemon = True
        timer.start()
        self.emit(
            "scenario.start",
            f"🎬 迟到探针编排已启动：cap=1、探针慢响应 3.2s；两组已启动；"
            f"{restart_delay}s 后自动重启 A 边车。请观察 A 旧探针迟到结果被丢弃、"
            f"B 组在槽位释放后继续探测。",
            level="success",
            started=started,
            restart_delay=restart_delay,
        )
        return {"started": started, "restart_delay": restart_delay, "config": preset}

    # ------------------------------------------------------------------ snapshot
    def group_snapshot(self, g: GroupRuntime) -> dict[str, Any]:
        now = time.monotonic()
        order: list[dict[str, Any]] = []
        if g.sidecar is not None and g.t0_mono is not None:
            order.append({
                "key": "sidecar",
                "label": "常驻 init 边车实例启动",
                "at": round(g.sidecar.started_mono - g.t0_mono, 3),
                "done": True,
                "detail": f"gen{g.sidecar.generation} / {g.sidecar.instance_id} / pid {g.sidecar.pid}",
            })
        if g.gate_opened_mono is not None and g.t0_mono is not None:
            order.append({
                "key": "gate",
                "label": "当前代次启动探针通过（闸门放行）",
                "at": round(g.gate_opened_mono - g.t0_mono, 3),
                "done": True,
                "detail": f"gen{g.gate_epoch} / 探针#{g.gate_probe_seq}",
            })
        if g.init_started_mono is not None and g.t0_mono is not None:
            order.append({
                "key": "init",
                "label": f"普通 init 启动（第 {g.init_run_count} 次）",
                "at": round(g.init_started_mono - g.t0_mono, 3),
                "done": True,
                "detail": f"pid {g.init_pid}",
            })
        if g.init_finished_mono is not None and g.t0_mono is not None:
            order.append({
                "key": "init_done",
                "label": "普通 init 成功退出",
                "at": round(g.init_finished_mono - g.t0_mono, 3),
                "done": g.init_status == "succeeded",
                "detail": f"实际耗时 {g.init_duration_actual}s / rc=0",
            })
        if g.main_started_mono is not None and g.t0_mono is not None:
            order.append({
                "key": "main",
                "label": "主进程启动",
                "at": round(g.main_started_mono - g.t0_mono, 3),
                "done": g.main_status == "running",
                "detail": f"pid {g.main_pid}",
            })

        return {
            "id": g.gid,
            "label": g.label,
            "port": g.port,
            "started": g.started,
            "phase": g.phase,
            "elapsed_seconds": g.elapsed(now),
            "restart_in_progress": g.restart_in_progress,
            "restart_count": g.restart_count,
            "sidecar": g.sidecar.to_dict() if g.sidecar else None,
            "gate": {
                "open": g.gate_open,
                "epoch": g.gate_epoch,
                "probe_seq": g.gate_probe_seq,
                "opened_at_rel": (
                    round(g.gate_opened_mono - g.t0_mono, 3)
                    if g.gate_opened_mono and g.t0_mono else None
                ),
            },
            "init": {
                "status": g.init_status,
                "run_count": g.init_run_count,
                "pid": g.init_pid,
                "pid_history": list(g.init_pid_history),
                "wait_to_start_seconds": g.wait_to_init_seconds,
                "started_at_rel": (
                    round(g.init_started_mono - g.t0_mono, 3)
                    if g.init_started_mono and g.t0_mono else None
                ),
                "finished_at_rel": (
                    round(g.init_finished_mono - g.t0_mono, 3)
                    if g.init_finished_mono and g.t0_mono else None
                ),
                "duration_actual": g.init_duration_actual,
                "logs": list(g.init_logs)[-40:],
            },
            "main": {
                "status": g.main_status,
                "pid": g.main_pid,
                "started_at_rel": (
                    round(g.main_started_mono - g.t0_mono, 3)
                    if g.main_started_mono and g.t0_mono else None
                ),
                "logs": list(g.main_logs)[-15:],
            },
            "stats": dict(g.stats),
            "probes": list(g.probes)[-24:],
            "order": order,
        }

    def snapshot(self, since_id: int = 0) -> dict[str, Any]:
        with self._events_lock:
            events = [e for e in self.events if e["id"] > since_id]
            last_id = self.events[-1]["id"] if self.events else 0
        return {
            "ok": True,
            "server_mono": round(time.monotonic() - self.boot_mono, 3),
            "config": self.config.to_dict(),
            "pool": self.pool.snapshot(),
            "groups": [self.group_snapshot(self.groups[gid]) for gid in GROUP_IDS],
            "events": events,
            "last_event_id": last_id,
        }
