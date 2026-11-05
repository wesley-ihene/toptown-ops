#!/usr/bin/env bash
set -euo pipefail

BACKUP="${1:?Pass the S2 backup path}"
APP=/home/clawadmin/.openclaw/workspace/toptown-ops/apps/taop-bale-control
LIVE="$APP/data/pglite"
STAMP=$(date +%Y%m%d-%H%M%S)
STAGE="$APP/data/pglite-rollback-stage-$STAMP"
OLD="$APP/data/pglite-before-rollback-$STAMP"

if pgrep -f 'server/index.mjs' >/dev/null; then
  echo 'ABORT: server process remains; live database was not touched' >&2
  exit 1
fi
test -f "$BACKUP"
test -d "$LIVE"
test ! -e "$STAGE"
test ! -e "$OLD"

node /home/clawadmin/.openclaw/workspace/toptown-ops/scripts/taop-0009-rollback/taop-restore-sql-on-disk.mjs "$BACKUP" "$STAGE"
mv "$LIVE" "$OLD"
if ! mv "$STAGE" "$LIVE"; then
  mv "$OLD" "$LIVE"
  echo 'ABORT: restored directory could not be installed; original directory put back' >&2
  exit 1
fi
echo "RESTORED: $BACKUP -> $LIVE; retained former live directory at $OLD"
