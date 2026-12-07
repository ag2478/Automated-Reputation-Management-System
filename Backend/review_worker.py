# ARMS review worker: the part that actually emails customers.
# 1) answers the dashboard on "review_queue" (add customer, list, send now, reviewed, opt out, remove, save link)
# 2) every 30s sends the review emails that are due: up to 3 emails, 2 weeks apart, until they click the link
# Runs on every back-end node next to auth_worker.py. Same .env (DB + RabbitMQ login).
# If SMTP_HOST is not set, emails go to outbox.log instead (demo mode).

import hashlib
import hmac
import json
import os
import smtplib
import socket
import threading
import time
from datetime import datetime, timedelta
from email.message import EmailMessage

import pika
import pymysql
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

HOST = socket.gethostname()
DB_NODES = [os.getenv("DB_HOST", "jxo-dev"), "jxo-dev", "aks55-dev", "ag2478-test"]
RMQ_NODES = [os.getenv("RMQ_HOST", "127.0.0.1"), "ag2478-dev", "ag2478-test", "ag2478-prod", "aks55-dev-1", "ojo-dev", "jxo-dev"]
RMQ_USER = os.getenv("RMQ_USER", "repo_user")
RMQ_PASS = os.getenv("RMQ_PASS", "repo_pass")

MAX_EMAILS = 3
WAIT = int(os.getenv("NUDGE_INTERVAL_SECONDS", str(14 * 24 * 3600)))   # 2 weeks (set to 120 for the demo)
TICK = 30
SITE = os.getenv("ARMS_PUBLIC_URL", "http://aks55-dev-1:7812")
SECRET = os.getenv("ARMS_SESSION_SECRET", "arms-dev-secret-change-me").encode()   # same as the front end
OUTBOX = os.path.join(os.path.dirname(os.path.abspath(__file__)), "outbox.log")


def db(sql, args=(), fetch=None):
    # same failover as auth_worker.py: first Galera node that answers
    for host in DB_NODES:
        try:
            conn = pymysql.connect(host=host, user=os.getenv("DB_USER", "arms_app"), password=os.getenv("DB_PASS", ""),
                                   database=os.getenv("DB_NAME", "reputation_app"), connect_timeout=3,
                                   autocommit=True, cursorclass=pymysql.cursors.DictCursor)
            break
        except Exception:
            continue
    else:
        raise ConnectionError("no database node reachable")
    try:
        with conn.cursor() as cur:
            count = cur.execute(sql, args)
            if fetch == "one":
                return cur.fetchone()
            if fetch == "all":
                return cur.fetchall()
            return cur.lastrowid if sql.startswith("INSERT") else count
    finally:
        conn.close()


def log(msg):
    print(f"{datetime.now():%H:%M:%S} {HOST} arms-review: {msg}", flush=True)
    try:
        db("INSERT INTO logs (source, level, message) VALUES (%s, 'INFO', %s)", (f"review:{HOST}"[:30], msg))
    except Exception:
        pass


def sig(customer_id):
    # signed links so nobody can click/unsubscribe someone else's customer
    return hmac.new(SECRET, f"link:{customer_id}".encode(), hashlib.sha256).hexdigest()[:20]


def send_email(to, subject, body):
    if not os.getenv("SMTP_HOST"):
        with open(OUTBOX, "a") as f:
            f.write(f"--- {datetime.now():%Y-%m-%d %H:%M:%S} from {HOST}\nTo: {to}\nSubject: {subject}\n\n{body}\n")
        return "outbox"
    msg = EmailMessage()
    msg["From"] = os.getenv("SMTP_FROM", os.getenv("SMTP_USER", ""))
    msg["To"], msg["Subject"] = to, subject
    msg.set_content(body)
    with smtplib.SMTP(os.getenv("SMTP_HOST"), int(os.getenv("SMTP_PORT", "587")), timeout=15) as s:
        s.starttls()
        s.login(os.getenv("SMTP_USER"), os.getenv("SMTP_PASS"))
        s.send_message(msg)
    return "smtp"


def send_due_emails():
    due = db("SELECT c.customer_id, c.name, c.email, c.nudges_sent, u.username, u.business_name "
             "FROM customers c JOIN users u ON u.user_id = c.user_id "
             "WHERE c.status = 'active' AND c.next_send_at <= NOW()", fetch="all")
    for c in due:
        n = c["nudges_sent"] + 1
        done = n >= MAX_EMAILS
        # claim it first: only one back-end node wins this UPDATE, so nobody gets the same email twice
        won = db("UPDATE customers SET nudges_sent = %s, next_send_at = %s, status = %s "
                 "WHERE customer_id = %s AND nudges_sent = %s AND status = 'active'",
                 (n, None if done else datetime.now() + timedelta(seconds=WAIT),
                  "limit_reached" if done else "active", c["customer_id"], c["nudges_sent"]))
        if won != 1:
            continue
        biz = c["business_name"] or c["username"]
        cid = c["customer_id"]
        subject = f"How was your visit to {biz}?" if n == 1 else f"Reminder: a quick review for {biz}?"
        body = (f"Hi {c['name']},\n\nThanks for choosing {biz}! A Google review would really help us:\n\n"
                f"    {SITE}/r/{cid}.{sig(cid)}\n\nThank you,\n{biz}\n\n"
                f"Stop these emails: {SITE}/u/{cid}.{sig(cid)}\n")
        try:
            how = send_email(c["email"], subject, body)
        except Exception as e:
            # give it back so the next tick tries again
            db("UPDATE customers SET nudges_sent = %s, next_send_at = NOW(), status = 'active' WHERE customer_id = %s",
               (c["nudges_sent"], cid))
            log(f"email to customer {cid} failed, retrying: {e}")
            continue
        db("INSERT INTO email_events (customer_id, nudge_number) VALUES (%s, %s)", (cid, n))
        log(f"REVIEW_EMAIL_SENT customer={cid} email {n}/{MAX_EMAILS} via {how}")


def scheduler():
    while True:
        try:
            send_due_emails()
        except Exception as e:
            log(f"scheduler error (retrying): {e}")
        time.sleep(TICK)


def handle(d):
    action = d.get("action")

    # links inside the customer's email (no login)
    if action in ("click", "unsubscribe"):
        cid = int(d.get("customer_id", 0))
        if not hmac.compare_digest(sig(cid), str(d.get("sig", ""))):
            return {"status": "error", "message": "This link is not valid."}
        if action == "unsubscribe":
            db("UPDATE customers SET status = 'opted_out', next_send_at = NULL WHERE customer_id = %s", (cid,))
            log(f"CUSTOMER_OPTED_OUT customer={cid}")
            return {"status": "success", "message": "You won't get any more emails."}
        db("UPDATE email_events SET link_clicked = TRUE WHERE customer_id = %s ORDER BY event_id DESC LIMIT 1", (cid,))
        db("UPDATE customers SET status = 'completed', next_send_at = NULL WHERE customer_id = %s AND status <> 'opted_out'", (cid,))
        log(f"REVIEW_LINK_CLICKED customer={cid}")
        row = db("SELECT u.google_review_link FROM customers c JOIN users u ON u.user_id = c.user_id "
                 "WHERE c.customer_id = %s", (cid,), fetch="one")
        return {"status": "success", "redirect": (row or {}).get("google_review_link") or ""}

    uid = d.get("user_id")   # set by the front end from the signed login cookie
    if not uid:
        return {"status": "error", "message": "Not logged in."}

    if action == "dashboard":
        user = db("SELECT username, business_name, google_review_link FROM users WHERE user_id = %s", (uid,), fetch="one")
        customers = db("SELECT customer_id, name, email, status, nudges_sent, "
                       "DATE_FORMAT(next_send_at, '%%Y-%%m-%%d %%H:%%i') AS next_send, "
                       "(SELECT DATE_FORMAT(MAX(sent_at), '%%Y-%%m-%%d %%H:%%i') FROM email_events e WHERE e.customer_id = c.customer_id) AS last_sent, "
                       "(SELECT COUNT(*) FROM email_events e WHERE e.customer_id = c.customer_id AND link_clicked) AS clicked "
                       "FROM customers c WHERE user_id = %s ORDER BY customer_id DESC", (uid,), fetch="all")
        stats = {s: sum(c["status"] == s for c in customers) for s in ("active", "completed", "opted_out")}
        stats["customers"] = len(customers)
        stats["emails"] = sum(c["nudges_sent"] for c in customers)
        return {"status": "success", "user": user, "customers": customers, "stats": stats, "node": HOST,
                "every": WAIT, "delivery": "SMTP" if os.getenv("SMTP_HOST") else "demo outbox (outbox.log)"}

    if action == "set_profile":
        link = (d.get("google_review_link") or "").strip()
        if link and not link.startswith("http"):
            return {"status": "error", "message": "The link should start with https://"}
        db("UPDATE users SET google_review_link = %s, business_name = %s WHERE user_id = %s",
           (link or None, (d.get("business_name") or "").strip() or None, uid))
        return {"status": "success", "message": "Saved."}

    if action == "add_customer":
        name = (d.get("name") or "").strip()
        email = (d.get("email") or "").strip().lower()
        if not name or "@" not in email:
            return {"status": "error", "message": "Enter a name and a valid email."}
        if not db("SELECT google_review_link FROM users WHERE user_id = %s", (uid,), fetch="one")["google_review_link"]:
            return {"status": "error", "message": "Save your Google review link first."}
        if db("SELECT 1 FROM customers WHERE user_id = %s AND email = %s", (uid, email), fetch="one"):
            return {"status": "error", "message": "That customer is already on your list."}
        cid = db("INSERT INTO customers (user_id, name, email, next_send_at) VALUES (%s, %s, %s, NOW())", (uid, name, email))
        log(f"CUSTOMER_ADDED customer={cid} user={uid}")
        return {"status": "success", "message": f"Added {name}. First email goes out in under {TICK} seconds."}

    # the rest act on one of this user's customers
    cid = int(d.get("customer_id") or 0)
    if not db("SELECT 1 FROM customers WHERE customer_id = %s AND user_id = %s", (cid, uid), fetch="one"):
        return {"status": "error", "message": "Customer not found."}
    if action == "send_now":
        db("UPDATE customers SET next_send_at = NOW() WHERE customer_id = %s AND status = 'active'", (cid,))
        return {"status": "success", "message": "Sending the next email now."}
    if action == "mark_reviewed":
        db("UPDATE customers SET status = 'completed', next_send_at = NULL WHERE customer_id = %s", (cid,))
        return {"status": "success", "message": "Marked as reviewed."}
    if action == "opt_out":
        db("UPDATE customers SET status = 'opted_out', next_send_at = NULL WHERE customer_id = %s", (cid,))
        return {"status": "success", "message": "Opted out."}
    if action == "remove":
        db("DELETE FROM email_events WHERE customer_id = %s", (cid,))
        db("DELETE FROM customers WHERE customer_id = %s", (cid,))
        return {"status": "success", "message": "Removed."}
    return {"status": "error", "message": f"Unknown action: {action}"}


def on_request(ch, method, props, body):
    try:
        answer = handle(json.loads(body))
    except Exception as e:
        log(f"request failed: {e}")
        answer = {"status": "error", "message": "Database temporarily unavailable."}
    answer["node"] = HOST
    if props.reply_to:
        ch.basic_publish(exchange="", routing_key=props.reply_to, body=json.dumps(answer, default=str),
                         properties=pika.BasicProperties(correlation_id=props.correlation_id))
    ch.basic_ack(delivery_tag=method.delivery_tag)


threading.Thread(target=scheduler, daemon=True).start()
while True:
    # same RabbitMQ failover idea as auth_worker.py: try each broker, reconnect if it drops
    for host in RMQ_NODES:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(
                host=host, credentials=pika.PlainCredentials(RMQ_USER, RMQ_PASS), heartbeat=60, socket_timeout=5))
            ch = conn.channel()
            ch.queue_declare(queue="review_queue", durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="review_queue", on_message_callback=on_request)
            log(f"listening on review_queue via broker {host}")
            ch.start_consuming()
        except Exception as e:
            print(f"broker {host} not available ({e}), trying the next one", flush=True)
    time.sleep(5)
