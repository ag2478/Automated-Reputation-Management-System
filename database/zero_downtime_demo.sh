#!/bin/bash
# Zero-downtime schema change demo: a writer inserts one row per second while the
# table's structure is changed with ALGORITHM=INPLACE, LOCK=NONE.
# Usage: bash database/zero_downtime_demo.sh   (needs sudo)
sudo -v
sudo mariadb -e "DROP TABLE IF EXISTS reputation_app.deploy_demo; CREATE TABLE reputation_app.deploy_demo (id INT AUTO_INCREMENT PRIMARY KEY, note VARCHAR(50), created_at TIMESTAMP(3) DEFAULT CURRENT_TIMESTAMP(3));"
( while true; do
    sudo mariadb -e "INSERT INTO reputation_app.deploy_demo (note) VALUES ('write')" \
      && echo "$(date +%T) write ok" || echo "$(date +%T) write FAILED"
    sleep 1
  done ) &
WRITER=$!
sleep 6
echo "$(date +%T) >>> running ALTER TABLE now"
sudo mariadb -e "ALTER TABLE reputation_app.deploy_demo ADD COLUMN version INT NOT NULL DEFAULT 1, ALGORITHM=INPLACE, LOCK=NONE;" \
  && echo "$(date +%T) >>> ALTER finished"
sleep 6
kill $WRITER; wait $WRITER 2>/dev/null
sudo mariadb -e "DESCRIBE reputation_app.deploy_demo; SELECT COUNT(1) AS rows_written FROM reputation_app.deploy_demo;"
echo "Done. Remove the demo table with: sudo mariadb -e 'DROP TABLE reputation_app.deploy_demo;'"
