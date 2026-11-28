#!/usr/bin/env bash
# Run the complete regression suite (unit + process-level end-to-end).
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONPATH="./.pylibs:${PYTHONPATH:-}"
exec python3 -m pytest tests -q "$@"
