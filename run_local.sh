#!/usr/bin/env bash
# 本地直接运行（不使用 Docker）：需要 Python 3.11+ 与 Flask。
#   python3 -m pip install -r requirements.txt   # 或 pip install --user flask
#   ./run_local.sh
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONUNBUFFERED=1
PORT="${PORT:-8000}"
exec python3 app/server.py
