#!/usr/bin/env python3
"""普通 init 容器子进程（每个 Pod 组一个）。

真实执行一段有耗时的初始化工作，成功后以退出码 0 退出；
编排器只有在它成功退出后才会启动主进程。
run 表示这是该组第几次运行普通 init —— 边车重启后该计数必须保持为 1。
"""

import argparse
import os
import sys
import time


def main():
    parser = argparse.ArgumentParser(description="Drill regular init container")
    parser.add_argument("--group", required=True, choices=["A", "B"])
    parser.add_argument("--run", type=int, default=1)
    parser.add_argument("--duration", type=float, default=0.8)
    args = parser.parse_args()

    started = time.monotonic()
    print(
        f"[init {args.group}#run{args.run}] regular init container started "
        f"pid={os.getpid()} duration={args.duration:.2f}s",
        flush=True,
    )

    steps = [
        ("加载配置与密钥", 0.25),
        ("初始化本地数据目录", 0.35),
        ("等待依赖就绪并执行迁移检查", 0.40),
    ]
    # 按比例把总耗时摊到各步骤，保证总时长约等于 args.duration。
    total_weight = sum(w for _, w in steps)
    for index, (name, weight) in enumerate(steps, start=1):
        step_seconds = max(0.05, args.duration * weight / total_weight)
        time.sleep(step_seconds)
        print(
            f"[init {args.group}#run{args.run}] step {index}/{len(steps)} "
            f"{name} done (+{time.monotonic() - started:.2f}s)",
            flush=True,
        )

    print(
        f"[init {args.group}#run{args.run}] init completed successfully "
        f"in {time.monotonic() - started:.2f}s, exit 0",
        flush=True,
    )
    sys.exit(0)


if __name__ == "__main__":
    main()
