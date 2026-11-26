#!/bin/bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
if [[ ! -f newton_bot.pid ]]; then
  echo "Newton is not running."
  exit 0
fi
read -r pid < newton_bot.pid || true
if [[ ! ${pid:-} =~ ^[1-9][0-9]*$ ]] || ! kill -0 "$pid" 2>/dev/null; then
  echo "Stale Newton PID file; no signal sent."
  exit 0
fi
# PID reuse: on Linux verify the checkout and the script before sending TERM.
# Refuse on platforms without /proc rather than signaling an unrelated PID.
if [[ ! -r /proc/$pid/cmdline ]] ||
   [[ "$(readlink -f "/proc/$pid/cwd")" != "$PWD" ]] ||
   ! grep -zFxq "newton_bot.py" "/proc/$pid/cmdline"; then
  echo "Could not verify this is Newton from this checkout. No signal sent." >&2
  exit 1
fi
kill -TERM "$pid"
echo "SIGTERM sent to Newton (PID $pid)."
