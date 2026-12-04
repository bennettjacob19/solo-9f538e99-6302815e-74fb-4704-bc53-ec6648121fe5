#!/usr/bin/env python3
"""引擎级时序自测：直接驱动 DrillEngine（不依赖 Flask / Docker）。

覆盖三个必测场景：
  1. ProbePool 动态上限与排队/占位语义；
  2. 迟到探针 + 边车重启（cap=1、慢探针）：旧代次“成功”结果必须被丢弃、
     不能放行；B 组在槽位释放后继续并先于 A 完成 init；全程不超并发上限；
  3. init 完成后边车重启：init 不重跑（run_count=1、PID 不变）、主进程 PID
     不变且心跳继续、新代次探针重新通过。

用法：python3 scripts/selftest.py
退出码 0 全部通过，非 0 有断言失败。
"""

from __future__ import annotations

import socket
import sys
import threading
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from sim.engine import DEFAULT_PORTS, DrillConfig, DrillEngine, ProbePool  # noqa: E402

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ PASS  {name}" + (f" — {detail}" if detail else ""))
    else:
        FAIL += 1
        print(f"  ❌ FAIL  {name}" + (f" — {detail}" if detail else ""))


def wait_until(pred, timeout: float = 45.0, interval: float = 0.1, label: str = "condition"):
    deadline = time.monotonic() + timeout
    last_exc = None
    while time.monotonic() < deadline:
        try:
            if pred():
                return True
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
        time.sleep(interval)
    raise AssertionError(f"等待超时: {label} (last={last_exc!r})")


def port_closed(port: int, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(0.3)
        try:
            sock.connect(("127.0.0.1", port))
            sock.close()
            time.sleep(0.15)
        except OSError:
            sock.close()
            return True
    return False


def scenario_pool() -> None:
    print("\n[场景 1] 共享探针池：上限、占位、排队、动态扩容")
    pool = ProbePool(1)
    t1 = pool.acquire()
    snap = pool.snapshot()
    check("cap=1 时首个探针占槽 active=1", snap["active"] == 1 and snap["limit"] == 1, str(snap))

    outcome = {"acquired": False}

    def queued_worker():
        token = pool.acquire()
        outcome["acquired"] = True
        pool.release(token)

    th = threading.Thread(target=queued_worker, daemon=True)
    th.start()
    time.sleep(0.4)
    check("槽位占满时第二个探针排队且不占位",
          not outcome["acquired"] and pool.snapshot()["waiting"] >= 1
          and pool.snapshot()["active"] == 1, str(pool.snapshot()))

    pool.set_limit(2)
    th.join(timeout=3)
    check("上限动态调到 2 后排队探针立即获得空位", outcome["acquired"] and not th.is_alive())
    pool.release(t1)
    check("释放后池归零", pool.snapshot()["active"] == 0)

    cfg = DrillConfig().clamp()
    eng = DrillEngine(DrillConfig(probe_concurrency=99))
    check("配置上限超界被夹紧到 8", eng.config.probe_concurrency == 8, str(eng.config.to_dict()))
    eng.update_config({"probe_concurrency": 0})
    check("配置下限被夹紧到 1 且池同步", eng.config.probe_concurrency == 1
          and eng.pool.snapshot()["limit"] == 1)
    eng.shutdown_all()


def scenario_late_probe_restart() -> None:
    print("\n[场景 2] 迟到探针 + 边车重启（cap=1，探针慢响应 3.0s）")
    cfg = DrillConfig(
        probe_concurrency=1,
        probe_interval=0.4,
        probe_latency=3.0,
        sidecar_ready_delay=0.5,
        init_duration=0.5,
    )
    eng = DrillEngine(cfg)
    gA, gB = eng.groups["A"], eng.groups["B"]
    max_active = 0
    stop_sampler = threading.Event()

    def sampler():
        nonlocal max_active
        while not stop_sampler.is_set():
            max_active = max(max_active, eng.pool.snapshot()["active"])
            time.sleep(0.02)

    sampler_thread = threading.Thread(target=sampler, daemon=True)
    sampler_thread.start()

    try:
        started = eng.start_all()
        check("两组均启动", started == ["A", "B"], str(started))

        # 等待 A 的首次探针拿到槽位且 HTTP 在途。
        wait_until(
            lambda: len(gA.probes) >= 1 and gA.probes[0].get("slot_at") is not None
            and gA.probes[0].get("finished_at") is None,
            timeout=15, label="A 首探针在途",
        )
        check("A 首探针属于 gen1", gA.probes[0]["epoch"] == 1, str(gA.probes[0]))

        # B 的探针应在池外排队（cap=1，A 仍在途）。
        wait_until(lambda: eng.pool.snapshot()["waiting"] >= 1, timeout=8, label="B 排队")
        b_probe = gB.probes[0]
        check("B 首探针已派发但尚未拿到槽位（继续等待）",
              b_probe.get("slot_at") is None and eng.pool.snapshot()["active"] == 1,
              f"pool={eng.pool.snapshot()}")

        # 确认 A 的慢请求确实已进入边车 handler 睡眠后再重启。
        time.sleep(0.9)
        ok, info = eng.restart_sidecar("A")
        check("网页式重启 A 边车被接受", ok is True, str(info))
        check("重启后代次立即切换为 gen2", gA.sidecar.generation == 2
              and gA.gate_open is False, f"gen={gA.sidecar.generation} gate={gA.gate_open}")

        # 等待旧代次迟到结果落地为 stale。
        wait_until(lambda: gA.stats["stale"] >= 1, timeout=25, label="A 迟到探针被标记 stale")
        stale_probes = [p for p in gA.probes if p["verdict"] == "stale"]
        check("至少 1 条旧代次探针被判定 stale", len(stale_probes) >= 1,
              f"stale={gA.stats['stale']}")
        late = stale_probes[0]
        check("关键：迟到的旧探针是【成功响应】(HTTP200+ready) 仍被丢弃",
              late["epoch"] == 1 and late["http_ok"] is True
              and late["observed_ready"] is True
              and late["observed_instance"] == gA.probes[0]["instance_id"],
              f"probe={ {k: late.get(k) for k in ('epoch','http_status','http_ok','observed_ready','observed_instance','verdict','run_ms')} }")
        check("迟到结果返回时重启已发生（耗时 > 2s，跨越重启点）",
              (late.get("run_ms") or 0) >= 2500, f"run_ms={late.get('run_ms')}")

        # A 的闸门必须由 gen2 打开，而不是 gen1 的迟到结果。
        wait_until(lambda: gA.gate_open and gA.gate_epoch == 2, timeout=30, label="A gen2 放行")
        check("A 闸门由当前 gen2 探针打开（gate_epoch=2）",
              gA.gate_epoch == 2 and gA.stats["success"] >= 1,
              f"gate_epoch={gA.gate_epoch} stats={gA.stats}")

        # B 不受 A 重启影响，正常放行并完成 init/main，且 B 先于 A 完成 init 启动。
        wait_until(lambda: gB.init_status == "succeeded" and gB.main_status == "running",
                   timeout=40, label="B 全链路完成")
        check("B 当前代次(gen1)探针放行", gB.gate_epoch == 1 and gB.stats["success"] >= 1,
              f"gate_epoch={gB.gate_epoch}")
        check("B 没有任何 stale 探针（未被 A 重启波及）", gB.stats["stale"] == 0, str(gB.stats))
        check("B 普通 init 只运行 1 次", gB.init_run_count == 1, f"run={gB.init_run_count}")
        check("B 主进程真实运行（pid 存活）",
              gB.main_pid is not None and gB.main_proc is not None and gB.main_proc.poll() is None,
              f"pid={gB.main_pid}")

        wait_until(lambda: gA.init_status == "succeeded" and gA.main_status == "running",
                   timeout=45, label="A 全链路完成")
        check("A 普通 init 只运行 1 次（迟到探针/重启未导致重跑或提前启动）",
              gA.init_run_count == 1, f"run={gA.init_run_count}")
        check("A init 启动发生在 gen2 放行之后",
              gA.init_started_mono is not None and gA.gate_opened_mono is not None
              and gA.init_started_mono >= gA.gate_opened_mono - 0.05)
        check("时序竞争结果：B 的普通 init 早于 A 启动（空位释放后正常组先行）",
              gB.init_started_mono < gA.init_started_mono,
              f"B wait={gB.wait_to_init_seconds}s / A wait={gA.wait_to_init_seconds}s")
        check("A 等到普通 init 的时间被实测记录且明显被慢探针/重启推迟（>=5.5s）",
              gA.wait_to_init_seconds is not None and gA.wait_to_init_seconds >= 5.5,
              f"A wait_to_init={gA.wait_to_init_seconds}s")
        check("B 等到普通 init 的时间被实测记录（>=4s，体现 cap=1 排队）",
              gB.wait_to_init_seconds is not None and gB.wait_to_init_seconds >= 4.0,
              f"B wait_to_init={gB.wait_to_init_seconds}s")

        # 并发上限全程未被突破。
        check("采样期间池在途数从未超过 cap=1", max_active <= 1, f"max_active={max_active}")
        overlap = []
        for g in (gA, gB):
            iv = [(p.get("slot_at"), p.get("finished_at"), p["seq"], g.gid)
                  for p in g.probes if p.get("slot_at") and p.get("finished_at")]
            iv.sort()
            for i in range(1, len(iv)):
                if iv[i][0] < iv[i - 1][1] - 0.001:
                    overlap.append((iv[i - 1], iv[i]))
        check("所有已完成探针的槽位区间互不重叠（cap 严格串行）", not overlap, f"overlap={overlap[:2]}")

        # 事件流包含关键记录。
        types = {e["type"] for e in eng.events}
        for wanted in ("probe.stale", "gate.open", "init.start", "init.succeeded",
                        "main.start", "sidecar.restart.requested", "sidecar.old-exited",
                        "sidecar.restarted"):
            check(f"事件流包含 {wanted}", wanted in types)

        # 边车/主进程都是真实存活的子进程。
        check("A/B 边车新实例进程存活",
              gA.sidecar.proc is not None and gA.sidecar.proc.poll() is None
              and gB.sidecar.proc is not None and gB.sidecar.proc.poll() is None)
    finally:
        stop_sampler.set()
        eng.reset()
        wait_until(lambda: port_closed(DEFAULT_PORTS["A"]) and port_closed(DEFAULT_PORTS["B"]),
                   timeout=8, label="端口回收")
        check("重置后 A/B 边车端口均已关闭（子进程已回收）",
              port_closed(DEFAULT_PORTS["A"]) and port_closed(DEFAULT_PORTS["B"]))
        eng.shutdown_all()


def scenario_restart_after_init_latch() -> None:
    print("\n[场景 3] init 完成后边车重启：init 不重跑、主进程不受影响")
    cfg = DrillConfig(
        probe_concurrency=2,
        probe_interval=0.3,
        probe_latency=0.2,
        sidecar_ready_delay=0.3,
        init_duration=0.4,
    )
    eng = DrillEngine(cfg)
    gA = eng.groups["A"]
    try:
        ok, msg = eng.start_group("A")
        check("单组 A 启动", ok, msg)
        wait_until(lambda: gA.main_status == "running", timeout=20, label="A 主进程运行")
        check("A 全链路在快速参数下完成",
              gA.init_status == "succeeded" and gA.gate_epoch == 1,
              f"init={gA.init_status} gate={gA.gate_epoch}")

        main_pid = gA.main_pid
        init_pid = gA.init_pid_history[0]
        old_sidecar_pid = gA.sidecar.pid
        old_sidecar_gen = gA.sidecar.generation
        logs_before = len(gA.main_logs)
        time.sleep(2.3)  # 让主进程产出若干心跳，并确保 gen1 探针循环已退出

        ok, info = eng.restart_sidecar("A")
        check("init 完成后重启 A 边车被接受", ok is True, str(info))
        wait_until(lambda: gA.gate_open and gA.gate_epoch == 2, timeout=25, label="gen2 探针放行")
        time.sleep(0.8)

        check("边车确实换了新进程（gen2 / 新 pid）",
              gA.sidecar.generation == 2 and gA.sidecar.pid != old_sidecar_pid
              and gA.sidecar.proc.poll() is None,
              f"old gen{old_sidecar_gen} pid {old_sidecar_pid} -> gen{gA.sidecar.generation} pid {gA.sidecar.pid}")
        check("普通 init 运行次数仍为 1（未因边车重启重跑）", gA.init_run_count == 1,
              f"run_count={gA.init_run_count}")
        check("普通 init 的 PID 历史只有最初一个", gA.init_pid_history == [init_pid],
              str(gA.init_pid_history))
        check("init 状态保持 succeeded", gA.init_status == "succeeded")
        check("主进程 PID 不变（边车重启不波及主进程）", gA.main_pid == main_pid,
              f"main_pid={gA.main_pid}")
        check("主进程仍存活", gA.main_proc is not None and gA.main_proc.poll() is None)
        wait_until(lambda: len(gA.main_logs) >= logs_before + 2, timeout=8, label="主进程心跳继续")
        check("主进程心跳日志在重启期间持续增长", len(gA.main_logs) > logs_before,
              f"{logs_before} -> {len(gA.main_logs)} 行")
        gen2_accepted = [p for p in gA.probes if p["epoch"] == 2 and p["verdict"] == "accepted"]
        check("新代次探针真实执行并通过（有 gen2 accepted 记录）", len(gen2_accepted) >= 1,
              f"stats={gA.stats}")
        check("快速场景下重启时无在途旧探针 → stale=0（栅栏逻辑在场景2专门验证）",
              gA.stats["stale"] == 0, f"stale={gA.stats['stale']}")

        # 再重置，确认清理。
        eng.reset()
        wait_until(lambda: port_closed(DEFAULT_PORTS["A"]), timeout=8, label="A 端口回收")
        check("重置后 A 端口关闭", port_closed(DEFAULT_PORTS["A"]))
    finally:
        eng.shutdown_all()


def main() -> int:
    print("=" * 78)
    print("K8s 原生边车放行时序演练 —— 引擎自测（真实子进程 + 真实 HTTP 探针）")
    print(f"Python {sys.version.split()[0]} · ROOT={ROOT}")
    print("=" * 78)
    for scenario in (scenario_pool, scenario_late_probe_restart, scenario_restart_after_init_latch):
        try:
            scenario()
        except Exception:  # noqa: BLE001
            global FAIL
            FAIL += 1
            print(f"  💥 场景 {scenario.__name__} 抛出异常:")
            traceback.print_exc()
    print("\n" + "=" * 78)
    print(f"自测结果：PASS={PASS}  FAIL={FAIL}")
    print("=" * 78)
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
