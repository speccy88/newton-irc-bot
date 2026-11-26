#!/bin/bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
if [[ -f newton_bot.pid ]]; then
  read -r pid < newton_bot.pid || true
  if [[ ${pid:-} =~ ^[1-9][0-9]*$ ]] && kill -0 "$pid" 2>/dev/null; then
    echo "PID file points to running process $pid; use stop_bot.sh or inspect the PID."
    exit 0
  fi
fi
if [[ -x ./venv/bin/python ]]; then
  python=./venv/bin/python
else
  python=python3
fi
"$python" newton_bot.py --check-config "$@"
nohup "$python" newton_bot.py "$@" >> newton_bot.log 2>&1 &
echo "Launch requested (PID $!); check newton_bot.log for readiness."
