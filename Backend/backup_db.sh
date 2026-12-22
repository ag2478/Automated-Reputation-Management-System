#!/usr/bin/env bash
set -euo pipefail
source "$HOME/Automated-Reputation-Management-System/Backend/.env"
OUT="$HOME/db_backups/${DB_NAME}_$(date +%F_%H%M).sql.gz"
mariadb-dump -h 127.0.0.1 -P 3307 -u "$DB_USER" -p"$DB_PASS" \
  --skip-ssl-verify-server-cert --single-transaction "$DB_NAME" | gzip > "$OUT"
find "$HOME/db_backups" -name "*.sql.gz" -mtime +7 -delete
echo "[OK] Off-node backup saved: $OUT"
