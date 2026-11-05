#!/usr/bin/env bash
set -euo pipefail

APP=/home/clawadmin/.openclaw/workspace/toptown-ops/apps/taop-bale-control
REPO=/home/clawadmin/.openclaw/workspace/toptown-ops
ROLLBACK_DIR="$REPO/scripts/taop-0009-rollback"
BACKUP=/home/clawadmin/taop-sql-backups/taop-bale-20261105-S2.sql.gz
SCRATCH=/tmp/taop-s2-restore-20261105

test ! -e "$BACKUP"
test ! -e "$SCRATCH"
test -f "$APP/migrations/0009_five_grade_bales.sql"
OLD_MIGRATIONS_ROOT=$(mktemp -d /tmp/taop-pre0009-XXXXXXXX)
git -C "$REPO" archive 21f2d812510a734c5ff2aab80d689583d0f25c47 apps/taop-bale-control/migrations | tar -x -C "$OLD_MIGRATIONS_ROOT"
OLD_MIGRATIONS="$OLD_MIGRATIONS_ROOT/apps/taop-bale-control"
test -f "$OLD_MIGRATIONS/migrations/0008_profile_branch.sql"
test ! -e "$OLD_MIGRATIONS/migrations/0009_five_grade_bales.sql"

STOPPED_AND_CLEAR=0
on_exit() {
  local status=$?
  trap - EXIT
  if (( status != 0 && STOPPED_AND_CLEAR )); then
    if pgrep -f 'server/index.mjs' >/dev/null; then
      echo 'ABORT: unexpected server process; no second start attempted' >&2
    else
      sudo -n systemctl start taop-bale || echo 'ABORT: old service could not be restarted' >&2
    fi
  fi
  exit "$status"
}
trap on_exit EXIT

sudo -n systemctl stop taop-bale
for _i in $(seq 1 30); do
  pgrep -f 'server/index.mjs' >/dev/null || break
  sleep 1
done
if pgrep -af 'server/index.mjs'; then
  echo 'ABORT: server process remains; database was not opened' >&2
  exit 1
fi
STOPPED_AND_CLEAR=1

cd "$OLD_MIGRATIONS"
node "$APP/scripts/dump-pglite-sql.mjs" "$APP/data/pglite" "$BACKUP"
node "$APP/scripts/verify-sql-backup.mjs" "$BACKUP"
node "$ROLLBACK_DIR/taop-restore-sql-on-disk.mjs" "$BACKUP" "$SCRATCH"
stat -c 'S2_BACKUP: %n %s bytes' "$BACKUP"
STOPPED_AND_CLEAR=0
sudo -n systemctl start taop-bale
