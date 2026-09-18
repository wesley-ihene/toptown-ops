#!/usr/bin/env bash
# Nightly logical SQL backup of TAOP Bale Control.
# Runs at 02:30 PNG time (18:30 server time) from clawadmin's crontab.
set -euo pipefail

APP_DIR="/home/clawadmin/.openclaw/workspace/toptown-ops/apps/taop-bale-control"
BACKUP_DIR="/home/clawadmin/taop-sql-backups"
KEEP=30
MIN_FREE_MB=2048
MIN_SIZE_BYTES=10000

cd "$APP_DIR"
mkdir -p "$BACKUP_DIR"
chmod 700 "$BACKUP_DIR"
STAMP=$(date +%Y%m%d-%H%M)
TARGET="$BACKUP_DIR/taop-bale-$STAMP.sql.gz"

echo "[$(date -Is)] starting logical SQL backup"
FREE_MB=$(df -Pm / | awk 'NR==2 {print $4}')
if [ "$FREE_MB" -lt "$MIN_FREE_MB" ]; then
  echo "[$(date -Is)] ABORT: only ${FREE_MB}MB free, need ${MIN_FREE_MB}MB"
  exit 1
fi

WAS_ACTIVE=$(systemctl is-active taop-bale.service || true)
if [ "$WAS_ACTIVE" = "active" ]; then
  sudo -n /usr/bin/systemctl stop taop-bale
fi
trap 'if [ "$WAS_ACTIVE" = "active" ]; then sudo -n /usr/bin/systemctl start taop-bale; fi' EXIT

if systemctl is-active --quiet taop-bale.service; then
  echo "[$(date -Is)] ABORT: taop-bale.service did not stop"
  exit 1
fi

node scripts/dump-pglite-sql.mjs data/pglite "$TARGET"
chmod 600 "$TARGET"

SIZE=$(stat -c%s "$TARGET")
if [ "$SIZE" -lt "$MIN_SIZE_BYTES" ]; then
  echo "[$(date -Is)] FAILED: $TARGET is only $SIZE bytes"
  exit 1
fi
node scripts/verify-sql-backup.mjs "$TARGET"

if [ "$WAS_ACTIVE" = "active" ]; then
  sudo -n /usr/bin/systemctl start taop-bale
fi
trap - EXIT

ls -1t "$BACKUP_DIR"/taop-bale-*.sql.gz 2>/dev/null | tail -n +$((KEEP + 1)) | while read -r old; do
  echo "[$(date -Is)] pruning $old"
  rm -f "$old"
done

echo "[$(date -Is)] OK: $TARGET ($SIZE bytes); logical restore verified"
