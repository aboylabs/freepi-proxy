#!/usr/bin/env bash
# Stop the detached Freepi proxy.
set -euo pipefail
PORT="${PORT:-20129}"
pids=$(ss -ltnp 2>/dev/null | grep ":$PORT " | grep -o 'pid=[0-9]*' | cut -d= -f2 | sort -u || true)
if [ -z "$pids" ]; then
  echo "tidak ada proxy yang listen di :$PORT"
  exit 0
fi
for p in $pids; do kill "$p" 2>/dev/null || true; done
sleep 0.5
echo "proxy di :$PORT dihentikan (pid: $pids)"
