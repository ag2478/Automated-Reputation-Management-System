#!/usr/bin/env python3
"""ARMS RabbitMQ Node Agent — Executes Portal Commands & RPC Controls."""

import ipaddress
import json
import os
import random
import socket
import subprocess
import threading
import time

import pika

LOCAL_HOST = socket.gethostname()
QUEUE_NAME = f"agent_{LOCAL_HOST}"

RMQ_USER = os.getenv("RMQ_USER", "repo_user")
RMQ_PASS = os.getenv("RMQ_PASS", "repo_pass")
REPO_DIR = os.getenv("REPO_DIR", os.path.expanduser("~/Automated-Reputation-Management-System"))

CLUSTER_HOSTS = [
    "100.80.61.81",   # ag2478-dev
    "100.79.190.69",  # ag2478-test
    "100.100.75.81",  # ag2478-prod
    "100.79.161.71",  # aks55-dev-1
    "100.110.5.44",   # ojo-dev
    "100.96.160.83",  # jxo-dev
]

TAILSCALE_NET = ipaddress.ip_network("100.64.0.0/10")
UFW_BIN = "/usr/sbin/ufw"
SYSTEMCTL_BIN = "/usr/bin/systemctl"


def is_protected_ip(raw_ip: str) -> bool:
    try:
        addr = ipaddress.ip_address(raw_ip.strip().strip("[]").split("%")[0])
        if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped:
            addr = addr.ipv4_mapped
        return addr.is_loopback or addr.is_unspecified or addr.is_multicast or (
            isinstance(addr, ipaddress.IPv4Address) and addr in TAILSCALE_NET
        )
    except ValueError:
        return True


def run_cmd(args: list, timeout: int = 25, extra_env: dict = None):
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout, env=env)
        return proc.returncode == 0, (proc.stdout or "").strip(), (proc.stderr or "").strip()
    except Exception as exc:
        return False, "", str(exc)


def execute_git_pull(restart_services: bool = True) -> dict:
    git_env = {"GIT_TERMINAL_PROMPT": "0"}
    ok, out, err = run_cmd(["git", "-C", REPO_DIR, "fetch", "--all", "--prune"], timeout=25, extra_env=git_env)
    if not ok:
        return {"ok": False, "host": LOCAL_HOST, "error": f"git fetch failed: {err or out}"}

    ok_b, branch, _ = run_cmd(["git", "-C", REPO_DIR, "rev-parse", "--abbrev-ref", "HEAD"], timeout=5)
    branch = branch if (ok_b and branch and branch != "HEAD") else "main"

    ok_r, out_r, err_r = run_cmd(
        ["git", "-C", REPO_DIR, "reset", "--hard", f"origin/{branch}"],
        timeout=15,
        extra_env=git_env,
    )
    if not ok_r:
        return {"ok": False, "host": LOCAL_HOST, "error": f"git reset failed: {err_r or out_r}"}

    _, commit, _ = run_cmd(["git", "-C", REPO_DIR, "log", "-1", "--oneline"], timeout=5)
    detail = f"Synced {branch} -> {commit}"
    print(f"[ARMS] Force git pull complete: {detail}", flush=True)

    if restart_services:
        def _delayed_restart():
            time.sleep(1.5)
            run_cmd(["sudo", "-n", SYSTEMCTL_BIN, "restart", "cluster_web.service"], timeout=10)
            run_cmd(["sudo", "-n", SYSTEMCTL_BIN, "restart", "rmq_agent"], timeout=10)

        threading.Thread(target=_delayed_restart, daemon=True).start()
        detail += " (restarting services in 1.5s)"

    return {"ok": True, "host": LOCAL_HOST, "detail": detail}


def handle_portal_command(cmd: dict):
    action = cmd.get("action")
    if action not in ("reboot", "git_pull", "block_ip", "unblock_ip"):
        return None

    if action == "block_ip":
        ip = cmd.get("ip", "")
        if is_protected_ip(ip):
            msg = f"Refused to block protected IP: {ip}"
            print(f"[ARMS] {msg}", flush=True)
            return {"ok": False, "host": LOCAL_HOST, "error": msg}
        ok, out, err = run_cmd(["sudo", "-n", UFW_BIN, "prepend", "deny", "from", ip], timeout=8)
        if not ok:
            ok, out, err = run_cmd(["sudo", "-n", UFW_BIN, "insert", "1", "deny", "from", ip], timeout=8)
        print(f"[ARMS] Block {ip} ({cmd.get('reason', '')}): ok={ok}", flush=True)
        return {"ok": ok, "host": LOCAL_HOST, "detail": out or f"Blocked {ip}", "error": err}

    if action == "unblock_ip":
        ip = cmd.get("ip", "")
        ok, out, err = run_cmd(["sudo", "-n", UFW_BIN, "--force", "delete", "deny", "from", ip], timeout=8)
        print(f"[ARMS] Unblock {ip}: ok={ok}", flush=True)
        return {"ok": ok, "host": LOCAL_HOST, "detail": out or f"Unblocked {ip}", "error": err}

    if action == "git_pull":
        return execute_git_pull(restart_services=bool(cmd.get("restart_services", True)))

    if action == "reboot":
        print("[ARMS] Rebooting VM in 2 seconds via RabbitMQ command...", flush=True)

        def _delayed_reboot():
            time.sleep(2.0)
            run_cmd(["sudo", "-n", SYSTEMCTL_BIN, "reboot"], timeout=10)

        threading.Thread(target=_delayed_reboot, daemon=True).start()
        return {"ok": True, "host": LOCAL_HOST, "detail": f"{LOCAL_HOST} rebooting in 2 seconds"}

    return None


# Only these ARMS services can be controlled by compose.py through the agent.
ALLOWED_SERVICES = {"mariadb", "rabbitmq-server", "nginx", "arms-backend", "arms-review", "arms-frontend"}
SERVICE_ACTIONS = {"start", "stop", "restart", "status"}


def service_control(action: str, service: str) -> dict:
    """start/stop/restart/status one allow-listed systemd service (used by compose.py)."""
    if action == "status":
        ok, out, err = run_cmd([SYSTEMCTL_BIN, "is-active", service], timeout=10)
    else:
        ok, out, err = run_cmd(["sudo", "-n", SYSTEMCTL_BIN, action, service], timeout=45)
    print(f"[ARMS] compose {action}:{service} -> ok={ok}", flush=True)
    return {"ok": ok, "host": LOCAL_HOST, "action": action, "service": service,
            "detail": (out or err or ("active" if ok else "inactive"))[:200]}


def handle_rpc_command(raw_text: str, parsed):
    """Fallback handler for legacy rmq_controller.py / trigger_git.py RPC calls."""
    cmd_name = ""
    if isinstance(parsed, dict):
        cmd_name = str(parsed.get("command") or parsed.get("cmd") or parsed.get("action") or "").lower()
    else:
        cmd_name = raw_text.strip().lower()

    if cmd_name in ("git_pull", "pull", "update"):
        return execute_git_pull(restart_services=True)
    if cmd_name in ("ping", "status", "health"):
        _, uptime, _ = run_cmd(["uptime", "-p"], timeout=5)
        return {"ok": True, "host": LOCAL_HOST, "status": "online", "uptime": uptime}

    # compose.py service control: plain "action:service" text, e.g. "status:nginx"
    if parsed is None and ":" in cmd_name:
        svc_action, _, service = cmd_name.partition(":")
        if svc_action in SERVICE_ACTIONS and service in ALLOWED_SERVICES:
            return service_control(svc_action, service)
        return {"ok": False, "host": LOCAL_HOST, "error": f"Service command not allowed: {cmd_name[:60]}"}

    # Add any additional custom RPC command branches here if needed
    return {"ok": False, "host": LOCAL_HOST, "error": f"Unrecognized command: {cmd_name or raw_text[:60]}"}


def send_rpc_reply(ch, properties, response_obj: dict):
    if not properties or not properties.reply_to:
        return
    ch.basic_publish(
        exchange="",
        routing_key=properties.reply_to,
        properties=pika.BasicProperties(
            correlation_id=properties.correlation_id,
            content_type="application/json",
        ),
        body=json.dumps(response_obj).encode("utf-8"),
    )


def on_message(ch, method, properties, body):
    # ACK immediately before any reboot or self-restart to prevent redelivery loops
    ch.basic_ack(delivery_tag=method.delivery_tag)

    raw_text = body.decode("utf-8", errors="replace").strip()
    parsed = None
    try:
        parsed = json.loads(raw_text)
    except Exception:
        pass

    result = None
    if isinstance(parsed, dict):
        result = handle_portal_command(parsed)
    if result is None:
        result = handle_rpc_command(raw_text, parsed)

    send_rpc_reply(ch, properties, result)


def connect_with_failover():
    creds = pika.PlainCredentials(RMQ_USER, RMQ_PASS)
    # Shuffle peer Tailscale IPs after trying localhost first for load balancing & resilience
    peers = list(CLUSTER_HOSTS)
    random.shuffle(peers)
    candidates = ["127.0.0.1"] + peers

    for host in candidates:
        try:
            params = pika.ConnectionParameters(
                host=host,
                port=5672,
                credentials=creds,
                heartbeat=60,
                blocked_connection_timeout=30,
                socket_timeout=8,
                connection_attempts=1,
            )
            conn = pika.BlockingConnection(params)
            print(f"[ARMS] Connected to RabbitMQ broker at {host} (queue: {QUEUE_NAME})", flush=True)
            return conn
        except Exception as exc:
            print(f"[ARMS] Broker {host} unavailable: {exc}", flush=True)
    return None


def main():
    while True:
        conn = connect_with_failover()
        if not conn:
            time.sleep(5)
            continue
        try:
            ch = conn.channel()
            ch.queue_declare(queue=QUEUE_NAME, durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue=QUEUE_NAME, on_message_callback=on_message, auto_ack=False)
            ch.start_consuming()
        except KeyboardInterrupt:
            try:
                conn.close()
            except Exception:
                pass
            break
        except Exception as exc:
            print(f"[ARMS] Connection dropped ({exc}); reconnecting in 5s...", flush=True)
            try:
                conn.close()
            except Exception:
                pass
            time.sleep(5)


if __name__ == "__main__":
    main()