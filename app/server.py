#!/usr/bin/env python3
"""Flask 时序演练页后端。

路由：
  GET  /                         演练页面
  GET  /api/health               健康检查（Compose healthcheck）
  GET  /api/state?since=<id>    全量快照 + 增量事件
  POST /api/config               更新共享参数（并发上限等）
  POST /api/start                启动两组演练
  POST /api/groups/<gid>/start   启动单组
  POST /api/groups/<gid>/restart-sidecar  重启指定组边车
  POST /api/reset                重置全部演练
  POST /api/scenario/late-probe  一键编排“迟到探针 + 边车重启”

启动：python app/server.py  （或 Docker Compose）
"""

from __future__ import annotations

import atexit
import os
import signal
import sys
from pathlib import Path

from flask import Flask, jsonify, request, send_from_directory

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from sim.engine import GROUP_IDS, DrillConfig, DrillEngine  # noqa: E402

STATIC_DIR = Path(__file__).resolve().parent / "static"

app = Flask(
    __name__,
    static_folder=str(STATIC_DIR),
    static_url_path="/static",
)
engine = DrillEngine()


@app.get("/")
def index():
    return send_from_directory(str(STATIC_DIR), "index.html")


@app.get("/api/health")
def health():
    return jsonify({"ok": True, "service": "k8s-sidecar-timing-drill"})


@app.get("/api/state")
def get_state():
    try:
        since = int(request.args.get("since", "0"))
    except ValueError:
        since = 0
    return jsonify(engine.snapshot(since_id=since))


@app.post("/api/config")
def update_config():
    patch = request.get_json(silent=True) or {}
    try:
        config = engine.update_config(patch)
    except (TypeError, ValueError) as exc:
        return jsonify({"ok": False, "error": f"参数非法: {exc}"}), 400
    return jsonify({"ok": True, "config": config, "pool": engine.pool.snapshot()})


@app.post("/api/start")
def start_all():
    started = engine.start_all()
    if not started:
        return jsonify({"ok": False, "error": "两组均已在演练中；如需重新开始请先重置"}), 409
    return jsonify({"ok": True, "started": started, "state": engine.snapshot()})


@app.post("/api/groups/<gid>/start")
def start_group(gid: str):
    if gid not in GROUP_IDS:
        return jsonify({"ok": False, "error": f"未知组: {gid}"}), 404
    ok, message = engine.start_group(gid)
    status = 200 if ok else 409
    return jsonify({"ok": ok, "message": message, "state": engine.snapshot()}), status


@app.post("/api/groups/<gid>/restart-sidecar")
def restart_sidecar(gid: str):
    if gid not in GROUP_IDS:
        return jsonify({"ok": False, "error": f"未知组: {gid}"}), 404
    ok, info = engine.restart_sidecar(gid)
    if not ok:
        return jsonify({"ok": False, "error": str(info)}), 409
    return jsonify({"ok": True, "restart": info})


@app.post("/api/reset")
def reset():
    engine.reset()
    return jsonify({"ok": True, "state": engine.snapshot()})


@app.post("/api/scenario/late-probe")
def scenario_late_probe():
    try:
        delay = float((request.get_json(silent=True) or {}).get("restart_delay", 1.6))
    except (TypeError, ValueError):
        delay = 1.6
    delay = min(10.0, max(0.2, delay))
    info = engine.run_late_probe_scenario(restart_delay=delay)
    return jsonify({"ok": True, "scenario": info})


def _graceful_shutdown(signum, frame):  # noqa: ARG001
    engine.shutdown_all()
    os._exit(0)


signal.signal(signal.SIGTERM, _graceful_shutdown)
signal.signal(signal.SIGINT, _graceful_shutdown)
atexit.register(engine.shutdown_all)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    host = os.environ.get("HOST", "0.0.0.0")
    app.run(host=host, port=port, threaded=True, debug=False, use_reloader=False)
