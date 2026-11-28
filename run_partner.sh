#!/usr/bin/env bash
# Start a standalone partner publication inbox service.
set -euo pipefail
cd "$(dirname "$0")"
ROOT="${PARTNER_ROOT:-./data/partner}"
HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8100}"
export PARTNER_ROOT="$ROOT"
exec env PYTHONPATH="./.pylibs:${PYTHONPATH:-}" \
  python3 -m uvicorn partner_service.api:create_app \
  --factory --host "$HOST" --port "$PORT"
