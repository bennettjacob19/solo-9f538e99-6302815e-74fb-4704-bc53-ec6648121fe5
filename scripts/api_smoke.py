#!/usr/bin/env python3
"""对已启动的 Flask 演练服务做 HTTP 级冒烟与完整场景校验。

用法：
  python3 scripts/api_smoke.py                 # 默认 http://127.0.0.1:8000
  BASE_URL=http://localhost:8000 python3 scripts/api_smoke.py

它会：健康检查 → 页面可达 → 调用一键迟到探针编排 → 轮询直到两组完成 →
断言 stale 迟到成功被丢弃、B 先于 A 的 init、init 不重跑 → 再手动重启 A
验证 gen3 与主进程 PID 不变 → reset。
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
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


def request(method: str, path: str, payload: dict | None = None, timeout: float = 15):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode()
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:  # type: ignore[name-defined]
        body = exc.read().decode()
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"raw": body}


def wait_state(pred, timeout=60, label="state"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        _status, state = request("GET", "/api/state")
        last = state
        if pred(state):
            return state
        time.sleep(0.8)
    raise AssertionError(f"等待超时: {label}; last groups={json.dumps(last and last.get('groups'), ensure_ascii=False)[:800]}")


def main() -> int:
    print(f"HTTP 冒烟目标: {BASE}")

    status, health = request("GET", "/api/health")
    check("GET /api/health 200", status == 200 and health.get("ok") is True, str(health))

    with urllib.request.urlopen(BASE + "/", timeout=10) as resp:
        html = resp.read().decode("utf-8", errors="replace")
    check("GET / 返回演练页面", resp.status == 200 and "原生边车放行时序演练台" in html, f"{len(html)} bytes")

    status, cfg_resp = request("POST", "/api/config", {
        "probe_concurrency": 1,
        "probe_interval": 0.4,
        "probe_latency": 3.0,
        "sidecar_ready_delay": 0.5,
        "init_duration": 0.5,
    })
    check("POST /api/config 生效且池上限=1",
          status == 200 and cfg_resp["config"]["probe_concurrency"] == 1
          and cfg_resp["pool"]["limit"] == 1, str(cfg_resp.get("pool")))

    status, scen = request("POST", "/api/scenario/late-probe", {"restart_delay": 1.4})
    check("POST /api/scenario/late-probe 启动编排", status == 200 and scen.get("ok") is True,
          str(scen)[:200])

    state = wait_state(
        lambda s: all(g["main"]["status"] == "running" for g in s["groups"])
        and any(g["stats"]["stale"] >= 1 for g in s["groups"]),
        timeout=70, label="迟到场景两组完成且出现 stale",
    )
    gA = next(g for g in state["groups"] if g["id"] == "A")
    gB = next(g for g in state["groups"] if g["id"] == "B")

    stale = [p for p in gA["probes"] if p["verdict"] == "stale"]
    check("A 存在迟到丢弃探针", gA["stats"]["stale"] >= 1 and len(stale) >= 1, str(gA["stats"]))
    if stale:
        p = stale[0]
        check("HTTP 层确认：迟到的旧代次探针为成功响应仍被栅栏丢弃",
              p["epoch"] == 1 and p["http_ok"] and p["observed_ready"],
              f"seq={p['seq']} status={p['http_status']} run={p['run_ms']}ms")
    check("A 最终由 gen2 闸门放行", gA["gate"]["epoch"] == 2 and gA["gate"]["open"],
          str(gA["gate"]))
    check("A 普通 init 仅 1 次", gA["init"]["run_count"] == 1, str(gA["init"]))
    check("B 由 gen1 正常放行且无 stale", gB["gate"]["epoch"] == 1 and gB["stats"]["stale"] == 0,
          str(gB["gate"]))
    check("B 的 init 早于 A 启动（空位释放后正常组先行）",
          gB["init"]["started_at_rel"] < gA["init"]["started_at_rel"],
          f"B={gB['init']['started_at_rel']}s A={gA['init']['started_at_rel']}s")
    check("两组都上报了等到 init 启动的时间",
          gA["init"]["wait_to_start_seconds"] is not None
          and gB["init"]["wait_to_start_seconds"] is not None,
          f"A={gA['init']['wait_to_start_seconds']} B={gB['init']['wait_to_start_seconds']}")
    check("共享池快照字段完整", all(k in state["pool"] for k in ("limit", "active", "waiting", "free")),
          str(state["pool"]))
    check("事件流包含关键事件类型",
          {"probe.stale", "gate.open", "init.start", "main.start",
           "sidecar.restart.requested"} <= {e["type"] for e in state["events"]},
          f"events={len(state['events'])}")

    # 手动再重启一次 A（此时 init 早已完成），验证 gen3 与 init 锁存。
    main_pid = gA["main"]["pid"]
    status, r = request("POST", "/api/groups/A/restart-sidecar")
    check("手动重启 A 边车返回 ok", status == 200 and r.get("ok") is True, str(r)[:200])
    state2 = wait_state(
        lambda s: next(g for g in s["groups"] if g["id"] == "A")["gate"]["epoch"] >= 3
        and next(g for g in s["groups"] if g["id"] == "A")["gate"]["open"],
        timeout=30, label="A gen3 放行",
    )
    gA2 = next(g for g in state2["groups"] if g["id"] == "A")
    check("二次重启后 A 到 gen3 且闸门重新打开", gA2["sidecar"]["generation"] == 3,
          f"gen={gA2['sidecar']['generation']}")
    check("init 仍只运行 1 次、主进程 PID 不变",
          gA2["init"]["run_count"] == 1 and gA2["main"]["pid"] == main_pid
          and gA2["main"]["status"] == "running",
          f"init_runs={gA2['init']['run_count']} main_pid={gA2['main']['pid']} (was {main_pid})")

    status, reset = request("POST", "/api/reset")
    check("POST /api/reset 200 且组回到空闲",
          status == 200 and all(g["phase"] == "idle" for g in reset["state"]["groups"]),
          str([g["phase"] for g in reset["state"]["groups"]]))

    print("\n" + "=" * 70)
    print(f"HTTP 冒烟结果：PASS={PASS}  FAIL={FAIL}")
    print("=" * 70)
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    import urllib.error  # noqa: E402

    sys.exit(main())
