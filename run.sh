#!/usr/bin/env bash
# Start the Freepi OpenAI-compatible proxy.
# Usage: ./run.sh [--port 20129] [--host 127.0.0.1]
set -euo pipefail
cd "$(dirname "$0")"
PORT="${PORT:-20129}"
HOST="${HOST:-127.0.0.1}"
while [ $# -gt 0 ]; do
  case "$1" in
    --port) PORT="$2"; shift 2;;
    --host) HOST="$2"; shift 2;;
    *) echo "unknown arg: $1" >&2; exit 2;;
  esac
done
exec .venv/bin/python -m uvicorn app:app --host "$HOST" --port "$PORT" --log-level info
