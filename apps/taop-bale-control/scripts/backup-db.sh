#!/usr/bin/env bash
#
# Nightly backup of the TAOP Bale Control database.
#
# PGLite is an embedded, single-process database with no online backup, so the
# service must be stopped while the directory is copied — otherwise the tarball
# can capture a half-written state, which is exactly how a backup ends up
# useless on the night you need it. The stop lasts a few seconds.
#
# Install (runs 02:30 Papua New Guinea time; the server clock is CEST/UTC+2,
# and PNG is UTC+10, so 02:30 PNG = 18:30 the previous day server time):
#
#   chmod +x scripts/backup-db.sh
#   crontab -e
#   30 18 * * * /home/clawadmin/.openclaw/workspace/toptown-ops/apps/taop-bale-control/scripts/backup-db.sh >> /home/clawadmin/taop-backup.log 2>&1
#
set -euo pipefail

APP_DIR="/home/clawadmin/.openclaw/workspace/toptown-ops/apps/taop-bale-control"
BACKUP_DIR="/home/clawadmin/taop-backups"
KEEP=14                    # nightly backups retained
MIN_FREE_MB=2048           # refuse to run below this — a full disk is what
                           # corrupted the database in the first place
MIN_SIZE_BYTES=1000000     # a good tarball is ~5 MB; anything tiny is a failure

cd "$APP_DIR"
mkdir -p "$BACKUP_DIR"
STAMP=$(date +%Y%m%d-%H%M)
TARGET="$BACKUP_DIR/pglite-$STAMP.tar.gz"

echo "[$(date -Is)] starting backup"

# 1. Refuse on low disk. A backup written to a full disk is worse than none:
#    it silently produces a zero-byte file that looks like protection.
FREE_MB=$(df -Pm / | awk 'NR==2 {print $4}')
if [ "$FREE_MB" -lt "$MIN_FREE_MB" ]; then
  echo "[$(date -Is)] ABORT: only ${FREE_MB}MB free, need ${MIN_FREE_MB}MB"
  exit 1
fi

# 2. Stop, copy, start — with the service restarted even if tar fails.
WAS_ACTIVE=$(systemctl is-active taop-bale || true)
sudo systemctl stop taop-bale
trap 'if [ "$WAS_ACTIVE" = "active" ]; then sudo systemctl start taop-bale; fi' EXIT

tar czf "$TARGET" data/pglite

if [ "$WAS_ACTIVE" = "active" ]; then sudo systemctl start taop-bale; fi
trap - EXIT

# 3. Verify. Size, then a real integrity test of the archive itself.
SIZE=$(stat -c%s "$TARGET")
if [ "$SIZE" -lt "$MIN_SIZE_BYTES" ]; then
  echo "[$(date -Is)] FAILED: $TARGET is only $SIZE bytes — removing"
  rm -f "$TARGET"
  exit 1
fi
if ! tar tzf "$TARGET" >/dev/null 2>&1; then
  echo "[$(date -Is)] FAILED: $TARGET is not a readable archive — removing"
  rm -f "$TARGET"
  exit 1
fi

echo "[$(date -Is)] OK: $TARGET ($((SIZE / 1024 / 1024)) MB)"

# 4. Retention — keep the newest $KEEP, delete the rest.
ls -1t "$BACKUP_DIR"/pglite-*.tar.gz 2>/dev/null | tail -n +$((KEEP + 1)) | while read -r old; do
  echo "[$(date -Is)] pruning $old"
  rm -f "$old"
done

echo "[$(date -Is)] done. $(ls -1 "$BACKUP_DIR"/pglite-*.tar.gz 2>/dev/null | wc -l) backup(s) held, $(df -Pm / | awk 'NR==2 {print $4}')MB free"
