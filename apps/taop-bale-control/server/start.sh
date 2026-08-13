#!/usr/bin/env bash
# Start TAOP Bale Control in the foreground (Ctrl+C to stop).
set -euo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)"
set -a; [ -f .env ] && . ./.env; set +a
exec node .output/server/index.mjs
