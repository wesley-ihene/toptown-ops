#!/usr/bin/env bash
# TAOP Bale Control — install as a toptown-ops module.
# Run this ON THE SERVER from the app directory's parent after unzipping:
#   bash server/install.sh
set -euo pipefail

APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
PORT="${PORT:-8090}"
cd "$APP_DIR"

# 1. Node 20+ required
if ! command -v node >/dev/null 2>&1; then
  echo "Node.js not found. Install Node 22 LTS first:"
  echo "  curl -fsSL https://deb.nodesource.com/setup_22.x | sudo -E bash - && sudo apt-get install -y nodejs"
  exit 1
fi
MAJOR="$(node -e 'console.log(process.versions.node.split(".")[0])')"
if [ "$MAJOR" -lt 20 ]; then
  echo "Node $MAJOR too old — Node 20+ required (found $(node -v))."
  exit 1
fi

# 2. Environment file (created once; edit as needed)
if [ ! -f .env ]; then
  SECRET="$(openssl rand -hex 32 2>/dev/null || head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  IP="$(hostname -I 2>/dev/null | awk '{print $1}')"
  cat > .env <<EOF
# TAOP Bale Control server config
BETTER_AUTH_SECRET=$SECRET
# The URL staff use in their browser — change if you put a domain/reverse proxy in front.
BETTER_AUTH_URL=http://${IP:-localhost}:$PORT
# Embedded Postgres data lives here — BACK THIS FOLDER UP.
PGLITE_DATA_DIR=$APP_DIR/data/pglite
PORT=$PORT
HOST=0.0.0.0
EOF
  echo "Wrote .env (port $PORT). Edit BETTER_AUTH_URL if you use a domain."
fi
mkdir -p data/pglite

# 3. Install dependencies and build a plain Node server
npm ci --no-audit --no-fund
NITRO_PRESET=node-server npm run build

if [ ! -f .output/server/index.mjs ]; then
  echo "Build finished but .output/server/index.mjs not found — check build output above."
  exit 1
fi

echo
echo "✔ Installed. Test-run with:   bash server/start.sh"
echo "  Then browse to the BETTER_AUTH_URL shown in .env"
echo "  To run permanently, install the systemd service — see SERVER-INSTALL.md"
