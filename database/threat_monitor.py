#!/usr/bin/env python3
"""ARMS database-side threat monitor.

Counts LOGIN_FAILED rows per username across ALL back end nodes (the logs
table is shared by the whole Galera cluster) and records an alert when a
user crosses the threshold inside the time window.
Run:  set -a; . ~/.monitor.env; set +a; python3 database/threat_monitor.py
"""
import os
import time
import pymysql

THRESHOLD = int(os.environ.get("THRESHOLD", "5"))
WINDOW_MIN = int(os.environ.get("WINDOW_MIN", "5"))
INTERVAL = int(os.environ.get("INTERVAL", "5"))
BLOCK_MIN = int(os.environ.get("BLOCK_MIN", "10"))

DETECT = """
SELECT SUBSTRING_INDEX(SUBSTRING_INDEX(message, '''', 2), '''', -1) AS username,
       COUNT(1) AS failures,
       COUNT(DISTINCT source) AS nodes_hit,
       MIN(created_at) AS first_seen,
       MAX(created_at) AS last_seen
FROM logs
WHERE message LIKE 'LOGIN_FAILED%%'
  AND created_at > NOW() - INTERVAL %s MINUTE
GROUP BY username
HAVING failures >= %s
"""


def connect():
    return pymysql.connect(
        unix_socket="/run/mysqld/mysqld.sock",
        user=os.environ["MON_USER"],
        password=os.environ["MON_PASS"],
        database="reputation_app",
        autocommit=True,
    )


def main():
    print(f"threat monitor: alert at >={THRESHOLD} failed logins per user "
          f"in {WINDOW_MIN} min, checking every {INTERVAL}s", flush=True)
    conn = None
    while True:
        try:
            if conn is None:
                conn = connect()
            with conn.cursor() as cur:
                cur.execute(DETECT, (WINDOW_MIN, THRESHOLD))
                for username, failures, nodes, first, last in cur.fetchall():
                    cur.execute(
                        "SELECT 1 FROM security_alerts WHERE username=%s "
                        "AND created_at > NOW() - INTERVAL %s MINUTE LIMIT 1",
                        (username, WINDOW_MIN))
                    if cur.fetchone():
                        continue
                    cur.execute(
                        "INSERT INTO security_alerts (username, failures, "
                        "nodes_hit, window_minutes, first_seen, last_seen) "
                        "VALUES (%s,%s,%s,%s,%s,%s)",
                        (username, failures, nodes, WINDOW_MIN, first, last))
                    print(f"[ALERT] {username}: {failures} failed logins "
                          f"across {nodes} back end node(s) between {first} "
                          f"and {last}. Recorded in security_alerts.",
                          flush=True)
                    cur.execute(
                        "INSERT INTO blocked_users (username, reason, "
                        "blocked_until) VALUES (%s,%s,NOW() + INTERVAL %s MINUTE) "
                        "ON DUPLICATE KEY UPDATE reason=VALUES(reason), "
                        "blocked_until=VALUES(blocked_until)",
                        (username, f"{failures} failed logins", BLOCK_MIN))
                    print(f"[RESPONSE] {username} blocked for {BLOCK_MIN} min "
                          f"(blocked_users).", flush=True)
        except pymysql.MySQLError as exc:
            print(f"[warn] database error: {exc}", flush=True)
            conn = None
        time.sleep(INTERVAL)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("stopped")
