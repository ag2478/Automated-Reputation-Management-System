# ARMS front end: serves the pages and sends every form to the back end through RabbitMQ.
#   register / login          -> Olu's auth_worker.py  on "fe_to_be_queue"
#   dashboard / customers     -> review_worker.py      on "review_queue"
# nginx (port 7812) load-balances requests across both front-end nodes (port 8081 on each).
# Final: runs on 2 front-end nodes (aks55-dev-1, ag2478-prod). Hostnames only, fails over across the RabbitMQ cluster.
# Port 8081 because the Infrastructure Portal (cluster_web.py) already uses 8080 on every VM.
# Sessions are a signed cookie (HMAC-SHA256), so either front-end node can serve a logged-in user.

import hashlib
import hmac
import json
import os
import socket
import time
import uuid
import pika
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# RabbitMQ cluster nodes (same list as rmq_agent.py); the first one that answers is used.
CLUSTER_HOSTS = ["ag2478-dev", "ag2478-test", "ag2478-prod", "aks55-dev-1", "ojo-dev", "jxo-dev"]
RABBIT_USER = os.getenv("RABBITMQ_USER", "repo_user")
RABBIT_PASS = os.getenv("RABBITMQ_PASS", "repo_pass")
BIND = os.getenv("FRONTEND_BIND", "0.0.0.0")   # 0.0.0.0 so nginx on the other front-end node can reach it
PORT = int(os.getenv("FRONTEND_PORT", "8081"))
NODE = socket.gethostname()                      # shown in the footer, proves which node served the page
SECRET = (os.getenv("ARMS_SESSION_SECRET") or "arms-dev-secret-change-me").encode()   # same value on every node
SESSION_HOURS = 8

STYLE = """<style>
*{box-sizing:border-box}body{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:#f4f6fb;color:#1c2333}
a{color:#2f5bea;text-decoration:none}
nav{display:flex;justify-content:space-between;align-items:center;padding:16px 32px;background:#fff;border-bottom:1px solid #e3e7f0}
.logo{font-weight:800;font-size:20px;color:#1c2333}.logo span{color:#2f5bea}
nav .links a{margin-left:20px;font-weight:600}
.btn{display:inline-block;background:#2f5bea;color:#fff;border:0;border-radius:8px;padding:12px 22px;font-weight:700;font-size:15px;cursor:pointer}
.btn.ghost{background:#fff;color:#2f5bea;border:1px solid #2f5bea}
.btn.sm{padding:6px 10px;font-size:13px;border-radius:6px}
.hero{max-width:960px;margin:0 auto;padding:72px 24px 40px;text-align:center}
.hero h1{font-size:42px;margin:0 0 16px}.hero p{font-size:18px;color:#4a5470;max-width:640px;margin:0 auto 28px}
.cards{max-width:960px;margin:0 auto;padding:0 24px 56px;display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:20px}
.card{background:#fff;border:1px solid #e3e7f0;border-radius:12px;padding:24px}
.card h3{margin:0 0 8px}.card p{margin:0;color:#4a5470}
.box{max-width:420px;margin:56px auto;background:#fff;border:1px solid #e3e7f0;border-radius:12px;padding:32px}
.box h1{margin:0 0 20px;font-size:26px}
label{display:block;font-weight:600;font-size:14px;margin:14px 0 6px}
input{width:100%;padding:11px 12px;border:1px solid #cdd3e1;border-radius:8px;font-size:15px}
.box .btn{width:100%;margin-top:22px}
#msg,.msg{min-height:22px;margin:14px 0 0;font-weight:600}.err{color:#c62828}.ok{color:#2e7d32}
.small{font-size:14px;color:#4a5470;text-align:center;margin-top:16px}
footer{text-align:center;color:#8a93ab;font-size:13px;padding:24px}
.wrap{max-width:1100px;margin:0 auto;padding:28px 24px}
.top{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap}
.top h1{margin:0;font-size:28px}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:14px;margin:22px 0}
.stat{background:#fff;border:1px solid #e3e7f0;border-radius:12px;padding:16px}
.stat b{display:block;font-size:28px}.stat span{color:#4a5470;font-size:14px}
.grid2{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:20px}
.row{display:flex;gap:10px}.row input{flex:1}.row .btn{white-space:nowrap}
table{width:100%;border-collapse:collapse;background:#fff;border:1px solid #e3e7f0;border-radius:12px;overflow:hidden;margin-top:20px}
th,td{padding:10px 12px;text-align:left;border-bottom:1px solid #eef1f6;font-size:14px;vertical-align:middle}
th{background:#f8f9fc;color:#4a5470;font-weight:700}
.pill{display:inline-block;padding:3px 10px;border-radius:99px;font-size:12px;font-weight:700}
.p-active{background:#e8f0ff;color:#2f5bea}.p-completed{background:#e7f6ea;color:#2e7d32}
.p-opted_out{background:#fdecea;color:#c62828}.p-limit_reached{background:#fff4e0;color:#a15c00}
.acts .btn{margin:2px}.muted{color:#8a93ab;font-size:13px}
.tablewrap{overflow-x:auto}
</style>"""

NAV = """<nav><a class="logo" href="/">AR<span>MS</span></a><div class="links">
<a href="/">Home</a><a href="/login">Log in</a><a class="btn" href="/register">Get started</a></div></nav>"""

FORM_SCRIPT = """<script>
form.onsubmit = async (e) => {
  e.preventDefault();
  msg.className = ""; msg.textContent = "Working...";
  const data = Object.fromEntries(new FormData(form));
  try {
    const answer = await (await fetch("/api/" + form.dataset.action, {method: "POST", body: JSON.stringify(data)})).json();
    if (answer.ok && form.dataset.action == "login") { location = "/welcome"; return; }
    msg.className = answer.ok ? "ok" : "err"; msg.textContent = answer.message;
  } catch (err) { msg.className = "err"; msg.textContent = "Could not reach the server"; }
};</script>"""


def page(title, body, nav=NAV):
    return (f"<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>"
            f"<title>{title} | ARMS</title>{STYLE}</head><body>{nav}{body}"
            f"<footer>ARMS: Automated Reputation Management System · IT 490 Group 8 · served by front-end node <b>{NODE}</b></footer>"
            f"</body></html>")


DASH_NAV = """<nav><a class="logo" href="/welcome">AR<span>MS</span></a><div class="links">
<a href="/welcome">Dashboard</a><a href="#" onclick="logout();return false">Log out</a></div></nav>"""

DASHBOARD = page("Dashboard", """
<div class="wrap">
  <h1 id="hi">Dashboard</h1><p class="muted" id="meta"></p>
  <div class="stats">
    <div class="stat"><b id="customers">-</b><span>Customers</span></div>
    <div class="stat"><b id="active">-</b><span>Waiting for review</span></div>
    <div class="stat"><b id="completed">-</b><span>Reviewed</span></div>
    <div class="stat"><b id="emails">-</b><span>Emails sent</span></div>
    <div class="stat"><b id="opted_out">-</b><span>Opted out</span></div>
  </div>
  <div class="grid2">
    <form class="card" id="prof"><h3>1. Your Google review link</h3>
      <label>Business name</label><input name="business_name" id="biz">
      <label>Google review link</label><input name="google_review_link" id="glink" placeholder="https://g.page/r/.../review">
      <button class="btn" style="margin-top:14px">Save</button><p class="msg" id="pmsg"></p></form>
    <form class="card" id="add"><h3>2. Add a customer</h3>
      <label>Name</label><input name="name" required>
      <label>Email</label><input name="email" type="email" required>
      <button class="btn" style="margin-top:14px">Send review request</button><p class="msg" id="amsg"></p></form>
  </div>
  <h3 style="margin-top:28px">3. Review requests</h3>
  <div class="tablewrap"><table><thead><tr><th>Customer</th><th>Email</th><th>Status</th><th>Emails</th><th>Last sent</th><th>Next email</th><th></th></tr></thead>
  <tbody id="rows"></tbody></table></div>
</div>
<script>
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => "&#" + c.charCodeAt(0) + ";");
const LABEL = {active: "Waiting", completed: "Reviewed", opted_out: "Opted out", limit_reached: "3 emails sent"};
async function api(action, data = {}) {
  const r = await fetch("/api/review/" + action, {method: "POST", body: JSON.stringify(data)});
  if (r.status == 401) location = "/login";
  return r.json();
}
function say(el, r) { el.className = "msg " + (r.status == "success" ? "ok" : "err"); el.textContent = r.message; load(); }
let filled = false;
async function load() {
  const d = await api("dashboard");
  if (d.status != "success") { meta.textContent = d.message; return; }
  hi.textContent = "Welcome, " + (d.user.business_name || d.user.username);
  const gap = d.every >= 86400 ? Math.round(d.every / 86400) + " days" : d.every + " seconds";
  meta.textContent = `Back-end node: ${d.node} · up to 3 emails, ${gap} apart · delivery: ${d.delivery}`;
  for (const k in d.stats) document.getElementById(k).textContent = d.stats[k];
  if (!filled) { biz.value = d.user.business_name || ""; glink.value = d.user.google_review_link || ""; filled = true; }
  rows.innerHTML = d.customers.map(c => `<tr><td>${esc(c.name)}</td><td>${esc(c.email)}</td>
    <td><span class="pill p-${c.status}">${LABEL[c.status]}</span>${c.clicked > 0 ? " clicked" : ""}</td>
    <td>${c.nudges_sent} / 3</td><td>${esc(c.last_sent || "-")}</td><td>${esc(c.next_send || "-")}</td>
    <td class="acts">${c.status == "active" ? `<button class="btn sm ghost" onclick="op('send_now',${c.customer_id})">Send now</button>
    <button class="btn sm ghost" onclick="op('mark_reviewed',${c.customer_id})">Reviewed</button>
    <button class="btn sm ghost" onclick="op('opt_out',${c.customer_id})">Opt out</button>` : ""}
    <button class="btn sm ghost" onclick="op('remove',${c.customer_id})">Remove</button></td></tr>`).join("")
    || '<tr><td colspan="7" class="muted">No customers yet.</td></tr>';
}
async function op(action, id) { say(amsg, await api(action, {customer_id: id})); }
prof.onsubmit = async e => { e.preventDefault(); say(pmsg, await api("set_profile", Object.fromEntries(new FormData(prof)))); };
add.onsubmit = async e => { e.preventDefault(); const r = await api("add_customer", Object.fromEntries(new FormData(add))); if (r.status == "success") add.reset(); say(amsg, r); };
async function logout() { await fetch("/api/logout", {method: "POST"}); location = "/login"; }
load(); setInterval(load, 10000);
</script>""", DASH_NAV)

PAGES = {
    "/": page("Home", """
<section class="hero">
  <h1>Get more Google reviews, automatically.</h1>
  <p>ARMS emails your customers a personal review link and follows up for you: up to 3 friendly reminders, 2 weeks apart, until they leave a review.</p>
  <a class="btn" href="/register">Create your account</a> &nbsp; <a class="btn ghost" href="/login">Log in</a>
</section>
<section class="cards">
  <div class="card"><h3>1. Add a customer</h3><p>Enter a customer's name and email after a visit or sale.</p></div>
  <div class="card"><h3>2. ARMS reaches out</h3><p>They get your Google review link by email, with automatic follow-ups.</p></div>
  <div class="card"><h3>3. Track your reviews</h3><p>See who was contacted and who already left a review.</p></div>
</section>
<p class="small">Hello World!!!</p>"""),

    "/register": page("Register", """
<div class="box"><h1>Create your account</h1>
<form id="form" data-action="register">
  <label>Business name</label><input name="business_name" placeholder="Joe's Auto Repair">
  <label>Username</label><input name="username" required>
  <label>Email</label><input name="email" type="email" required>
  <label>Password</label><input name="password" type="password" required minlength="6">
  <button class="btn">Register</button></form>
<p id="msg"></p><p class="small">Already have an account? <a href="/login">Log in</a></p></div>""" + FORM_SCRIPT),

    "/login": page("Log in", """
<div class="box"><h1>Log in</h1>
<form id="form" data-action="login">
  <label>Username</label><input name="username" required>
  <label>Password</label><input name="password" type="password" required>
  <button class="btn">Log in</button></form>
<p id="msg"></p><p class="small">New to ARMS? <a href="/register">Create an account</a></p></div>""" + FORM_SCRIPT),
}


# ---------- signed session cookie: "user_id:username:expiry.signature" ----------

def sign(text):
    return hmac.new(SECRET, text.encode(), hashlib.sha256).hexdigest()


def make_session(user):
    value = f"{int(user['user_id'])}:{user['username']}:{int(time.time()) + SESSION_HOURS * 3600}"
    return f"{value}.{sign(value)}"


def read_session(cookie_header):
    for part in (cookie_header or "").split(";"):
        name, _, token = part.strip().partition("=")
        if name == "arms_session" and "." in token:
            value, _, sig = token.rpartition(".")
            uid, _, rest = value.partition(":")
            username, _, expiry = rest.rpartition(":")
            if hmac.compare_digest(sign(value), sig) and expiry.isdigit() and int(expiry) > time.time():
                return {"user_id": int(uid), "username": username}
    return None


# ---------- RabbitMQ RPC ----------

LAST_GOOD = []   # the broker that worked last time gets tried first (skips nodes that are down)


def connect():
    # try the last good broker, then each RabbitMQ cluster node until one answers
    for host in LAST_GOOD + [h for h in CLUSTER_HOSTS if h not in LAST_GOOD]:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(
                host=host, credentials=pika.PlainCredentials(RABBIT_USER, RABBIT_PASS),
                socket_timeout=3, blocked_connection_timeout=5))
            LAST_GOOD[:] = [host]
            return conn
        except Exception:
            continue
    LAST_GOOD.clear()
    raise ConnectionError("no RabbitMQ node reachable")


def rpc(queue, msg):
    # put the message on a back-end queue and wait (max 10s) for the answer
    connection = connect()
    channel = connection.channel()
    reply_queue = channel.queue_declare(queue="", exclusive=True).method.queue
    answers = []
    channel.basic_consume(queue=reply_queue, auto_ack=True,
                          on_message_callback=lambda ch, m, p, body: answers.append(json.loads(body)))
    channel.basic_publish(exchange="", routing_key=queue, body=json.dumps(msg),
                          properties=pika.BasicProperties(reply_to=reply_queue, correlation_id=str(uuid.uuid4()), expiration="10000"))
    for _ in range(20):
        connection.process_data_events(time_limit=0.5)
        if answers:
            break
    connection.close()
    return answers[0] if answers else None


def ask_backend(msg):
    # register / login go to Olu's auth_worker on "fe_to_be_queue"
    answer = rpc("fe_to_be_queue", msg)
    if not answer:
        return {"ok": False, "message": "The back end did not answer"}, None
    ok = answer.get("status") == "success"
    done = "Account created! You can log in now." if msg["action"] == "register" else "Logged in"
    return {"ok": ok, "message": answer.get("message") or (done if ok else "Something went wrong")}, answer.get("user")


REVIEW_ACTIONS = ("dashboard", "set_profile", "add_customer", "send_now", "mark_reviewed", "opt_out", "remove")


class Handler(BaseHTTPRequestHandler):
    def send(self, text, status=200, kind="text/html; charset=utf-8", headers=()):
        body = text.encode()
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        for h in headers:
            self.send_header(*h)
        self.end_headers()
        self.wfile.write(body)

    def json(self, obj, status=200, headers=()):
        self.send(json.dumps(obj), status, "application/json", headers)

    def redirect(self, where):
        self.send_response(302)
        self.send_header("Location", where)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):    # open a page
        path = self.path.split("?")[0]
        if path == "/health":   # used by compose.py deploy and to check each front-end node
            return self.json({"node": NODE, "status": "up"})
        if path == "/welcome":
            return self.send(DASHBOARD) if read_session(self.headers.get("Cookie")) else self.redirect("/login")
        if path.startswith(("/r/", "/u/")):   # review link / unsubscribe link from a customer email
            token = path[3:]
            cid, _, sig = token.partition(".")
            action = "click" if path.startswith("/r/") else "unsubscribe"
            try:
                answer = rpc("review_queue", {"action": action, "customer_id": int(cid), "sig": sig}) if cid.isdigit() else None
            except Exception:
                answer = None
            if answer and answer.get("status") == "success" and answer.get("redirect"):
                return self.redirect(answer["redirect"])
            text = (answer or {}).get("message") or ("Thank you!" if answer else "This link is not valid.")
            return self.send(page("ARMS", f'<div class="box"><h1>{"Thank you!" if action == "click" else "Unsubscribed"}</h1><p>{text}</p></div>'))
        html = PAGES.get(path)
        if html is None:
            return self.send(page("Not found", '<div class="box"><h1>Page not found</h1><a href="/">Go home</a></div>'), 404)
        self.send(html)

    def do_POST(self):   # form submitted
        parts = self.path.split("?")[0].strip("/").split("/")     # api/<action> or api/review/<action>
        try:
            msg = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            if not isinstance(msg, dict):
                msg = {}
        except Exception:
            msg = {}
        try:
            if parts[:2] == ["api", "logout"]:
                return self.json({"ok": True}, headers=[("Set-Cookie", "arms_session=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax")])
            if len(parts) == 2 and parts[0] == "api" and parts[1] in ("register", "login"):
                msg["action"] = parts[1]
                result, user = ask_backend(msg)
                if result["ok"] and parts[1] == "login" and user:
                    cookie = f"arms_session={make_session(user)}; Path=/; Max-Age={SESSION_HOURS * 3600}; HttpOnly; SameSite=Lax"
                    return self.json(result, headers=[("Set-Cookie", cookie)])
                return self.json(result)
            if len(parts) == 3 and parts[:2] == ["api", "review"] and parts[2] in REVIEW_ACTIONS:
                session = read_session(self.headers.get("Cookie"))
                if not session:
                    return self.json({"status": "error", "message": "Please log in again."}, 401)
                msg.update(action=parts[2], user_id=session["user_id"])   # user comes from the signed cookie only
                answer = rpc("review_queue", msg)
                return self.json(answer or {"status": "error", "message": "The review service did not answer"})
            return self.json({"ok": False, "message": "Unknown action"}, 404)
        except Exception:
            self.json({"ok": False, "status": "error", "message": "Can't reach RabbitMQ"})


print(f"ARMS front end on {NODE}, listening on {BIND}:{PORT}")
ThreadingHTTPServer((BIND, PORT), Handler).serve_forever()
