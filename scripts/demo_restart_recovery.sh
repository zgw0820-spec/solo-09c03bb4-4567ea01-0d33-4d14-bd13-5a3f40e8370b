#!/usr/bin/env bash
# Live demo for the restart residual-quota fix.
#
# Boots the real API (uvicorn) twice with planted leftover spill directories,
# drives it over HTTP with curl-equivalent requests, and verifies:
#   Act 1: countable residual bytes are deducted after restart and a small
#          job still runs; permission recovery reclaims the residual.
#   Act 2: an unreadable residual pauses new grants; queued jobs continue in
#          FIFO order after permissions are restored, without resubmission.
#
# Usage:
#   ./scripts/demo_restart_recovery.sh
#   PYTHON=/path/to/venv/bin/python ./scripts/demo_restart_recovery.sh \
#       --workdir /tmp/my-demo
#
# The API's original demo (normal query / 422 / parallel queue / cancel /
# spill-limit) is still available via:  ./scripts/demo.sh http://localhost:8000
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="${PYTHON:-python3}"

exec "$PY" "$HERE/restart_recovery_demo.py" "$@"
