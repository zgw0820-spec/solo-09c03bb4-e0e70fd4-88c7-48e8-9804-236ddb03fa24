#!/usr/bin/env bash
# 不依赖 Docker，在本机直接启动 Web + 两部模拟分机（用于开发/自测）。
# 依赖：python3 且已安装 fastapi、uvicorn（pip install --user fastapi "uvicorn[standard]"）。
# 用法：scripts/run_local.sh   （Ctrl-C 会一并停止三个进程）
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="${LOG_DIR:-/tmp/duty-dial-logs}"
mkdir -p "$LOG_DIR"

PY="${PYTHON:-python3}"
if [ -x "$ROOT/.venv/bin/python" ]; then
  PY="$ROOT/.venv/bin/python"
fi
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"

PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT INT TERM

start_ext() {
  local key="$1" number="$2" name="$3" sip_port="$4" http_port="$5"
  EXT_NUMBER="$number" EXT_NAME="$name" \
  SIP_PORT="$sip_port" HTTP_PORT="$http_port" \
  CONTACT_HOST="127.0.0.1" CONTACT_PORT="$sip_port" \
    "$PY" "$ROOT/ext/sim_extension.py" >"$LOG_DIR/$key.log" 2>&1 &
  PIDS+=("$!")
  echo "[run_local] $key  SIP/UDP 127.0.0.1:$sip_port  HTTP http://127.0.0.1:$http_port  log=$LOG_DIR/$key.log"
}

start_ext ext1 1001 "一号分机" 5061 8081
start_ext ext2 1002 "二号分机" 5062 8082

# 等待分机控制接口
for port in 8081 8082; do
  for _ in $(seq 1 50); do
    if "$PY" -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:$port/healthz',timeout=1).status==200 else 1)" 2>/dev/null; then
      break
    fi
    sleep 0.2
  done
done

echo "[run_local] web  http://127.0.0.1:8000  log=$LOG_DIR/web.log"
cd "$ROOT/web"
SIP_BIND_HOST="0.0.0.0" SIP_BIND_PORT="15060" \
SIP_VIA_HOST="127.0.0.1" SIP_VIA_PORT="15060" \
EXT1_NUMBER=1001 EXT1_NAME="一号分机" \
EXT1_SIP_HOST="127.0.0.1" EXT1_SIP_PORT="5061" EXT1_HTTP_URL="http://127.0.0.1:8081" \
EXT2_NUMBER=1002 EXT2_NAME="二号分机" \
EXT2_SIP_HOST="127.0.0.1" EXT2_SIP_PORT="5062" EXT2_HTTP_URL="http://127.0.0.1:8082" \
  exec "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port 8000
