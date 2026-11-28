#!/usr/bin/env bash
# Start the authoring platform (attachment service + externalization workflow).
set -euo pipefail
cd "$(dirname "$0")"
ROOT="${ATTACHMENT_ROOT:-./data/platform}"
HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8000}"
export ATTACHMENT_ROOT="$ROOT"
# Optional: preconfigure partner addresses from a seed file at startup.
# export PARTNER_SEED_FILE=./examples/partner_seed.json
exec env PYTHONPATH="./.pylibs:${PYTHONPATH:-}" \
  python3 -m uvicorn attachment_service.api:create_app \
  --factory --host "$HOST" --port "$PORT"
