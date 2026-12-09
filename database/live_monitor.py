#!/usr/bin/env python3
"""ARMS live database view (read-only). Run:
   set -a; . ~/.viewer.env; set +a; python3 database/live_monitor.py
   Then open http://jxo-dev:8081/"""
import os
import html
import time
import pymysql
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "8081"))
WANT = ("wsrep_cluster_size", "wsrep_cluster_status", "wsrep_local_state_comment",
        "wsrep_ready", "wsrep_incoming_addresses")


def conn():
    return pymysql.connect(unix_socket="/run/mysqld/mysqld.sock",
                           user=os.environ["VIEW_USER"],
                           password=os.environ["VIEW_PASS"],
                           database="reputation_app", connect_timeout=3)


def cell(v):
    s = "" if v is None else str(v)
    return html.escape(s if len(s) <= 28 else s[:25] + "...")


def render(title, cols, rows):
    head = "".join(f"<th>{html.escape(c)}</th>" for c in cols)
    body = "".join("<tr>" + "".join(f"<td>{cell(v)}</td>" for v in r) + "</tr>"
                   for r in rows)
    if not body:
        body = f"<tr><td colspan='{len(cols)}'>none</td></tr>"
    return f"<h2>{html.escape(title)}</h2><table><tr>{head}</tr>{body}</table>"


def select(cur, sql):
    cur.execute(sql)
    return [d[0] for d in cur.description], cur.fetchall()


def build():
    parts = []
    try:
        c = conn()
        with c.cursor() as cur:
            cur.execute("SHOW GLOBAL STATUS")
            st = {k: v for k, v in cur.fetchall() if k in WANT}
            ok = st.get("wsrep_cluster_status") == "Primary"
            cls = "good" if ok else "bad"
            parts.append(
                "<h2>Galera cluster</h2><div class='cards'>"
                f"<div class='card {cls}'><b>{html.escape(st.get('wsrep_cluster_size', '?'))}</b>"
                "<span>nodes in cluster</span></div>"
                f"<div class='card {cls}'><b>{html.escape(st.get('wsrep_cluster_status', '?'))}</b>"
                "<span>cluster status</span></div>"
                f"<div class='card'><b>{html.escape(st.get('wsrep_local_state_comment', '?'))}</b>"
                "<span>this node</span></div></div>"
                f"<p class='small'>Nodes: {html.escape(st.get('wsrep_incoming_addresses', '?'))}</p>")
            cur.execute("SELECT COUNT(*) FROM users")
            n = cur.fetchone()[0]
            cols, rows = select(cur, "SELECT * FROM users ORDER BY 1 DESC LIMIT 10")
            parts.append(render(f"Accounts ({n} total, newest first, long values shortened)", cols, rows))
            cols, rows = select(cur, "SELECT created_at, source, message FROM logs ORDER BY created_at DESC LIMIT 12")
            parts.append(render("Latest logs (source = back end node)", cols, rows))
            cols, rows = select(cur, "SELECT username, failures, nodes_hit, created_at FROM security_alerts ORDER BY created_at DESC LIMIT 5")
            parts.append(render("Security alerts", cols, rows))
            cols, rows = select(cur, "SELECT username, reason, blocked_until, (blocked_until > NOW()) AS active FROM blocked_users ORDER BY blocked_at DESC LIMIT 5")
            parts.append(render("Blocked users", cols, rows))
        c.close()
    except Exception as exc:
        parts.append(f"<div class='card bad'><b>Database not reachable</b><span>{html.escape(str(exc))}</span></div>")
    return "".join(parts)


CSS = """body{font-family:system-ui,sans-serif;margin:24px;background:#0f1722;color:#e6edf5}
h1{margin:0 0 4px}h2{margin:22px 0 6px;color:#9cc2ff;font-size:16px}
table{border-collapse:collapse;width:100%;font-size:13px}
th,td{border:1px solid #2a3a50;padding:5px 8px;text-align:left}th{background:#18263a}
.cards{display:flex;gap:12px}.card{background:#18263a;border:1px solid #2a3a50;padding:12px 18px;border-radius:8px}
.card b{display:block;font-size:26px}.card span{font-size:12px;color:#9fb0c5}
.good{border-color:#2e9e5b}.bad{border-color:#d9534f}.small{font-size:12px;color:#9fb0c5}"""


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.split("?")[0] not in ("/", "/index.html"):
            self.send_error(404)
            return
        page = ("<!doctype html><html><head><meta charset='utf-8'>"
                "<meta http-equiv='refresh' content='3'><title>ARMS database live view</title>"
                f"<style>{CSS}</style></head><body><h1>ARMS database live view &ndash; {html.escape(os.uname().nodename)}</h1>"
                f"<p class='small'>Read-only. Refreshes every 3 seconds. {time.strftime('%Y-%m-%d %H:%M:%S')} (server time)</p>"
                f"{build()}</body></html>").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(page)))
        self.end_headers()
        self.wfile.write(page)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    print(f"live view on port {PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()
