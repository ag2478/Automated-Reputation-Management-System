#!/usr/bin/env python3
import json
import os
import sys
import uuid
import pika
from dotenv import load_dotenv

# Load .env explicitly from the Backend folder
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

RMQ_HOST = os.getenv("RMQ_HOST", "127.0.0.1")
RMQ_USER = os.getenv("RMQ_USER", "repo_user")
RMQ_PASS = os.getenv("RMQ_PASS", "repo_pass")
QUEUE_NAME = "fe_to_be_queue"

GREEN = "\033[92m"
YELLOW = "\033[93m"
RED = "\033[91m"
CYAN = "\033[96m"
RESET = "\033[0m"


def connect_rmq():
    creds = pika.PlainCredentials(RMQ_USER, RMQ_PASS)
    params = pika.ConnectionParameters(
        host=RMQ_HOST, port=5672, credentials=creds, socket_timeout=5
    )
    return pika.BlockingConnection(params)


def send_rpc(conn, ch, reply_q, payload, timeout_sec=10):
    corr_id = str(uuid.uuid4())
    response = []

    def on_response(c, m, props, body):
        if props.correlation_id == corr_id:
            response.append(json.loads(body.decode()))

    tag = ch.basic_consume(queue=reply_q, on_message_callback=on_response, auto_ack=True)
    ch.basic_publish(
        exchange="",
        routing_key=QUEUE_NAME,
        body=json.dumps(payload).encode(),
        properties=pika.BasicProperties(
            reply_to=reply_q,
            correlation_id=corr_id,
            expiration=str(timeout_sec * 1000),
        ),
    )

    for _ in range(timeout_sec * 2):
        conn.process_data_events(time_limit=0.5)
        if response:
            break

    ch.basic_cancel(tag)
    return response[0] if response else {"status": "timeout", "message": "No response (DB or worker offline)"}


def main():
    print(f"\n{CYAN}=== ARMS Backend Live Demo & Health Check ==={RESET}")
    try:
        conn = connect_rmq()
        ch = conn.channel()
        reply_q = ch.queue_declare(queue="", exclusive=True).method.queue
    except Exception as e:
        print(f"{RED}[FAIL] Could not connect to RabbitMQ at {RMQ_HOST}: {e}{RESET}")
        sys.exit(1)

    # Test 1: Ping / Active Node Check
    print(f"\n{CYAN}[Test 1] RPC Ping & Active Backend Node Check{RESET}")
    ping_res = send_rpc(conn, ch, reply_q, {"action": "ping"}, timeout_sec=5)
    if ping_res.get("status") == "success":
        node = ping_res.get("node", "unknown")
        print(f"{GREEN}[PASS] Backend responded: '{ping_res.get('message')}' (Handled by: {node}){RESET}")
    else:
        print(f"{RED}[FAIL] Ping failed: {ping_res}{RESET}")

    # Test 2: Brute-Force Rate Limiter (6 bad logins)
    print(f"\n{CYAN}[Test 2] Brute-Force Rate Limiter (6 Bad Logins){RESET}")
    test_user = f"demo_lockout_{uuid.uuid4().hex[:6]}"
    for attempt in range(1, 7):
        res = send_rpc(
            conn, ch, reply_q,
            {"action": "login", "username": test_user, "password": "wrongpassword"},
            timeout_sec=10,
        )
        msg = res.get("message", str(res))
        if attempt == 6 and "Too many" in msg:
            print(f"  Attempt {attempt}: {GREEN}[PASS - BLOCKED] {msg}{RESET}")
        elif res.get("status") == "timeout":
            print(f"  Attempt {attempt}: {YELLOW}[WARN - TIMEOUT] {msg}{RESET}")
        else:
            print(f"  Attempt {attempt}: {msg}")

    conn.close()
    print(f"\n{CYAN}=== Demo Complete ==={RESET}\n")


if __name__ == "__main__":
    main()
