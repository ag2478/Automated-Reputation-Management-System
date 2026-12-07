#!/usr/bin/env python3
"""ARMS Backend Auth Worker — HA RabbitMQ + Galera Failover, Rate Limiting & Triple Logging."""

import hashlib
import hmac
import json
import logging
import os
import random
import re
import secrets
import signal
import socket
import sys
import time
from collections import defaultdict
from datetime import datetime

import pika
import pymysql
from dotenv import load_dotenv

load_dotenv()

LOCAL_HOST = socket.gethostname()
QUEUE_NAME = "fe_to_be_queue"
LOG_QUEUE = "logs"

# Logging to stdout (captured by systemd journalctl & rsyslog)
logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s {LOCAL_HOST} arms-backend [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("arms-backend")

# Environment credentials
DB_USER = os.getenv("DB_USER", "arms_app")
DB_PASS = os.getenv("DB_PASS") or os.getenv("DB_PASSWORD", "")
DB_NAME = os.getenv("DB_NAME", "reputation_app")
DB_PORT = int(os.getenv("DB_PORT", "3306"))

RMQ_USER = os.getenv("RMQ_USER", "repo_user")
RMQ_PASS = os.getenv("RMQ_PASS", "repo_pass")

# Galera DB cluster nodes (tries .env DB_HOST first, then fails over)
GALERA_NODES = ["jxo-dev", "aks55-dev", "ag2478-test"]
ENV_DB_HOST = os.getenv("DB_HOST")
if ENV_DB_HOST and ENV_DB_HOST not in GALERA_NODES:
    GALERA_NODES.insert(0, ENV_DB_HOST)

# RabbitMQ cluster nodes (Tailscale IPs from rmq_agent.py)
RMQ_CLUSTER_HOSTS = [
    "100.80.61.81",   # ag2478-dev
    "100.79.190.69",  # ag2478-test
    "100.100.75.81",  # ag2478-prod
    "100.79.161.71",  # aks55-dev-1
    "100.110.5.44",   # ojo-dev
    "100.96.160.83",  # jxo-dev
]
ENV_RMQ_HOST = os.getenv("RMQ_HOST")

# Security: PBKDF2 iterations (matches arms_db.py) & Brute-Force Rate Limiter
ITERATIONS = 200_000
FAILED_LOGINS = defaultdict(list)
MAX_ATTEMPTS = 5
WINDOW_SECONDS = 60

SHUTTING_DOWN = False
ACTIVE_CHANNEL = None


def handle_shutdown(signum, frame):
    """Graceful shutdown for zero-downtime rolling deployments."""
    global SHUTTING_DOWN
    SHUTTING_DOWN = True
    logger.info("Received signal %s — finishing in-flight request before exit.", signum)
    if ACTIVE_CHANNEL and ACTIVE_CHANNEL.is_open:
        try:
            ACTIVE_CHANNEL.stop_consuming()
        except Exception:
            pass


signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)


# ---------- Password Hashing (100% compatible with arms_db.py) ----------

def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode(), salt.encode(), ITERATIONS
    ).hex()
    return f"pbkdf2_sha256${ITERATIONS}${salt}${digest}"


def verify_password(password: str, stored: str) -> bool:
    try:
        _, iterations, salt, digest = stored.split("$")
        check = hashlib.pbkdf2_hmac(
            "sha256", password.encode(), salt.encode(), int(iterations)
        ).hex()
        return hmac.compare_digest(check, digest)
    except ValueError:
        return False


# ---------- Brute-Force Rate Limiter ----------

def is_rate_limited(key: str) -> bool:
    now = time.time()
    FAILED_LOGINS[key] = [t for t in FAILED_LOGINS[key] if now - t < WINDOW_SECONDS]
    return len(FAILED_LOGINS[key]) >= MAX_ATTEMPTS


# ---------- MariaDB Galera Failover Connection ----------

def connect_db():
    last_err = None
    for host in GALERA_NODES:
        try:
            return pymysql.connect(
                host=host,
                port=DB_PORT,
                user=DB_USER,
                password=DB_PASS,
                database=DB_NAME,
                connect_timeout=3,
                autocommit=True,
                cursorclass=pymysql.cursors.DictCursor,
            )
        except Exception as exc:
            last_err = exc
            logger.warning("DB node %s unreachable: %s", host, exc)
    raise ConnectionError(f"All Galera DB nodes unreachable. Last error: {last_err}")


# ---------- Triple-Layer Audit Logging ----------

def emit_log(ch, level: str, message: str):
    """Logs to stdout/rsyslog, MariaDB logs table, and RabbitMQ logs queue."""
    if level == "ERROR":
        logger.error(message)
    elif level == "WARN":
        logger.warning(message)
    else:
        logger.info(message)

    # 1. MariaDB logs table
    try:
        conn = connect_db()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO logs (source, level, message) VALUES (%s, %s, %s)",
                    (f"be:{LOCAL_HOST}"[:30], level, message),
                )
        finally:
            conn.close()
    except Exception:
        pass

    # 2. RabbitMQ central logs queue (matches send_log.py format)
    if ch and ch.is_open:
        try:
            ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            line = f"{ts} {LOCAL_HOST} backend [{level}]: {message}"
            ch.basic_publish(exchange="", routing_key=LOG_QUEUE, body=line.encode())
        except Exception:
            pass


# ---------- Auth Handlers ----------

def handle_register(ch, data: dict) -> dict:
    username = (data.get("username") or "").strip()
    email = (data.get("email") or "").strip().lower()
    password = data.get("password") or ""
    business_name = (data.get("business_name") or "").strip() or None

    if not username or not email or not password:
        return {"status": "error", "message": "Username, email, and password are required."}
    if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email):
        return {"status": "error", "message": "Please enter a valid email address."}
    if len(password) < 6:
        return {"status": "error", "message": "Password must be at least 6 characters."}

    try:
        conn = connect_db()
    except Exception as exc:
        emit_log(ch, "ERROR", f"Register DB connection failed: {exc}")
        return {"status": "error", "message": "Database temporarily unavailable."}

    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO users (username, email, password_hash, business_name) "
                "VALUES (%s, %s, %s, %s)",
                (username, email, hash_password(password), business_name),
            )
            user_id = cur.lastrowid
        emit_log(ch, "INFO", f"Registered user '{username}' (id={user_id})")
        return {
            "status": "success",
            "message": "Account created! You can now log in.",
            "user_id": user_id,
            "node": LOCAL_HOST,
        }
    except pymysql.err.IntegrityError as exc:
        field = "email" if "email" in str(exc).lower() else "username"
        emit_log(ch, "WARN", f"Registration rejected: duplicate {field} ('{username}')")
        return {"status": "error", "message": f"That {field} is already registered."}
    except Exception as exc:
        emit_log(ch, "ERROR", f"Registration error: {exc}")
        return {"status": "error", "message": "Registration failed."}
    finally:
        conn.close()


def handle_login(ch, data: dict) -> dict:
    identifier = (data.get("username") or data.get("email") or "").strip()
    password = data.get("password") or ""

    if not identifier or not password:
        return {"status": "error", "message": "Username and password are required."}

    rate_key = identifier.lower()
    if is_rate_limited(rate_key):
        emit_log(ch, "WARN", f"LOGIN_BLOCKED (rate limit exceeded) for '{identifier}'")
        return {
            "status": "error",
            "message": "Too many failed login attempts. Try again in 1 minute.",
        }

    try:
        conn = connect_db()
    except Exception as exc:
        emit_log(ch, "ERROR", f"Login DB connection failed: {exc}")
        return {"status": "error", "message": "Database temporarily unavailable."}

    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT user_id, username, email, business_name, password_hash "
                "FROM users WHERE username = %s OR email = %s",
                (identifier, identifier.lower()),
            )
            user = cur.fetchone()

        if user and verify_password(password, user["password_hash"]):
            FAILED_LOGINS.pop(rate_key, None)
            emit_log(ch, "INFO", f"LOGIN_SUCCESS for '{user['username']}'")
            return {
                "status": "success",
                "message": "Login successful!",
                "node": LOCAL_HOST,
                "user": {
                    "user_id": user["user_id"],
                    "username": user["username"],
                    "email": user["email"],
                    "business_name": user["business_name"],
                },
            }

        FAILED_LOGINS[rate_key].append(time.time())
        emit_log(ch, "WARN", f"LOGIN_FAILED for '{identifier}'")
        return {"status": "error", "message": "Invalid username or password."}
    except Exception as exc:
        emit_log(ch, "ERROR", f"Login error: {exc}")
        return {"status": "error", "message": "Login failed."}
    finally:
        conn.close()


# ---------- RabbitMQ RPC Callback & Failover Loop ----------

def on_request(ch, method, props, body):
    try:
        data = json.loads(body.decode("utf-8", errors="replace"))
    except Exception:
        data = {}

    action = (data.get("action") or "").lower()
    if action == "register":
        response = handle_register(ch, data)
    elif action == "login":
        response = handle_login(ch, data)
    elif action == "ping":
        response = {"status": "success", "message": f"pong from {LOCAL_HOST}", "node": LOCAL_HOST}
    else:
        response = {"status": "error", "message": f"Unknown action: {action}"}

    if props and props.reply_to:
        ch.basic_publish(
            exchange="",
            routing_key=props.reply_to,
            properties=pika.BasicProperties(
                correlation_id=props.correlation_id,
                content_type="application/json",
            ),
            body=json.dumps(response).encode("utf-8"),
        )
    ch.basic_ack(delivery_tag=method.delivery_tag)


def connect_rmq():
    creds = pika.PlainCredentials(RMQ_USER, RMQ_PASS)
    peers = list(RMQ_CLUSTER_HOSTS)
    random.shuffle(peers)
    candidates = []
    if ENV_RMQ_HOST:
        candidates.append(ENV_RMQ_HOST)
    candidates.append("127.0.0.1")
    for p in peers:
        if p not in candidates:
            candidates.append(p)

    for host in candidates:
        try:
            params = pika.ConnectionParameters(
                host=host,
                port=5672,
                credentials=creds,
                heartbeat=60,
                blocked_connection_timeout=30,
                socket_timeout=5,
                connection_attempts=1,
            )
            conn = pika.BlockingConnection(params)
            logger.info("Connected to RabbitMQ broker at %s", host)
            return conn
        except Exception as exc:
            logger.warning("RabbitMQ broker %s unavailable: %s", host, exc)
    return None


def main():
    global ACTIVE_CHANNEL
    logger.info("Starting ARMS auth_worker on %s...", LOCAL_HOST)
    while not SHUTTING_DOWN:
        conn = connect_rmq()
        if not conn:
            logger.error("No RabbitMQ brokers reachable. Retrying in 5s...")
            time.sleep(5)
            continue
        try:
            ch = conn.channel()
            ACTIVE_CHANNEL = ch
            ch.queue_declare(queue=QUEUE_NAME, durable=True)
            ch.queue_declare(queue=LOG_QUEUE, durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=QUEUE_NAME, on_message_callback=on_request, auto_ack=False)
            logger.info("Listening on '%s' (prefetch_count=1)...", QUEUE_NAME)
            ch.start_consuming()
        except Exception as exc:
            if not SHUTTING_DOWN:
                logger.error("RabbitMQ connection dropped (%s); reconnecting in 5s...", exc)
                time.sleep(5)
        finally:
            ACTIVE_CHANNEL = None
            try:
                if conn and conn.is_open:
                    conn.close()
            except Exception:
                pass
    logger.info("ARMS auth_worker shut down cleanly.")


if __name__ == "__main__":
    main()
