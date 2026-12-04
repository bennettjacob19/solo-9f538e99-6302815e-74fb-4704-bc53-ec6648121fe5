#!/usr/bin/env python3
"""主进程（业务容器）子进程。

普通 init 成功后才会被编排器拉起；启动后常驻并周期性输出心跳，
供演练页确认主进程真实存活、且边车重启不会影响它（PID 不变）。
"""

import argparse
import os
import signal
import sys
import time


def main():
    parser = argparse.ArgumentParser(description="Drill main application process")
    parser.add_argument("--group", required=True, choices=["A", "B"])
    parser.add_argument("--heartbeat", type=float, default=2.0)
    args = parser.parse_args()

    stopping = False

    def handle_signal(signum, frame):  # noqa: ARG001
        nonlocal stopping
        stopping = True
        print(f"[main {args.group}] received signal {signum}, exiting", flush=True)
        sys.exit(0)

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    started = time.monotonic()
    print(
        f"[main {args.group}] main process started pid={os.getpid()} "
        f"after init success, heartbeat={args.heartbeat}s",
        flush=True,
    )
    beat = 0
    while not stopping:
        beat += 1
        print(
            f"[main {args.group}] heartbeat #{beat} uptime={time.monotonic() - started:.1f}s "
            f"pid={os.getpid()} alive",
            flush=True,
        )
        time.sleep(args.heartbeat)


if __name__ == "__main__":
    main()
