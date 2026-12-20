#!/usr/bin/env bash
# Start Freepi proxy detached (survives terminal close), wait until it answers, print URL.
set -euo pipefail
cd "$(dirname "$0")"
PORT="${PORT:-20129}"
mkdir -p data
if ss -ltn 2>/dev/null | grep -q ":$PORT "; then
  echo "proxy sudah jalan di http://127.0.0.1:$PORT"
  exit 0
fi
setsid nohup .venv/bin/python -m uvicorn app:app --host 127.0.0.1 --port "$PORT" >> data/server.log 2>&1 < /dev/null &
for i in $(seq 1 40); do
  if curl -fsS -o /dev/null "http://127.0.0.1:$PORT/api/status" 2>/dev/null; then
    echo "proxy jalan di http://127.0.0.1:$PORT (log: data/server.log)"
    exit 0
  fi
  sleep 0.25
done
echo "gagal start; cek data/server.log" >&2
tail -20 data/server.log >&2 || true
exit 1
