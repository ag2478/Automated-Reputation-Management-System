#!/usr/bin/env python3
"""ARMS Infrastructure Portal — Active-Active RabbitMQ Monitor, DDoS Mitigation & RMQ Control."""

import base64
import collections
import concurrent.futures
import ipaddress
import json
import os
import re
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODES = [
    ("ag2478-dev", "100.80.61.81"),
    ("ag2478-test", "100.79.190.69"),
    ("ag2478-prod", "100.100.75.81"),
    ("aks55-dev-1", "100.79.161.71"),
    ("ojo-dev", "100.110.5.44"),
    ("jxo-dev", "100.96.160.83"),
]
NODE_MAP = dict(NODES)

LOCAL_HOST = socket.gethostname()
RMQ_USER = os.getenv("RMQ_USER", "repo_user")
RMQ_PASS = os.getenv("RMQ_PASS", "repo_pass")
WEB_HOST = os.getenv("WEB_HOST", "0.0.0.0")
WEB_PORT = int(os.getenv("WEB_PORT", "8080"))

# Slow-link tuning (override in /etc/default/cluster_web if needed)
TCP_TIMEOUT = float(os.getenv("TCP_TIMEOUT", "2.5"))
API_TIMEOUT = float(os.getenv("API_TIMEOUT", "5.0"))
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "8.0"))
FAIL_THRESHOLD = int(os.getenv("FAIL_THRESHOLD", "2"))
SLOW_MS = int(os.getenv("SLOW_MS", "400"))
STALE_GRACE_SEC = float(os.getenv("STALE_GRACE_SEC", "60.0"))

# DDoS detection & mitigation thresholds
DDOS_CONN_THRESHOLD = int(os.getenv("DDOS_CONN_THRESHOLD", "40"))
DDOS_SYN_THRESHOLD = int(os.getenv("DDOS_SYN_THRESHOLD", "15"))
DDOS_AMQP_THRESHOLD = int(os.getenv("DDOS_AMQP_THRESHOLD", "25"))
AUTO_MITIGATE = os.getenv("AUTO_MITIGATE", "false").lower() in ("1", "true", "yes", "on")
SAFELIST_IPS = {x.strip() for x in os.getenv("SAFELIST_IPS", "").split(",") if x.strip()}

UFW_BIN = "/usr/sbin/ufw"
TAILSCALE_NET = ipaddress.ip_network("100.64.0.0/10")
PORTS_TO_CHECK = (4369, 5672, 15672, 25672)

_LAST_GOOD_API = (LOCAL_HOST, "127.0.0.1")
_PORT_MISSES = {(h, p): 0 for h, _ in NODES for p in PORTS_TO_CHECK}
_PORT_WAS_UP = {(h, p): False for h, _ in NODES for p in PORTS_TO_CHECK}
_LAST_API_CACHE = {"ts": 0.0, "source": None, "nodes": [], "conns": [], "queues": []}

_STATE_LOCK = threading.Lock()
_ACTIVE_ADMIN_IPS = set()
_MITIGATION_LOG = collections.deque(maxlen=25)
_AUTO_MITIGATE_ENABLED = AUTO_MITIGATE

_CACHE_LOCK = threading.Lock()
_CACHE_BYTES = json.dumps({
    "served_by": LOCAL_HOST,
    "web_port": WEB_PORT,
    "timestamp": "Initializing...",
    "api_source": None,
    "api_error": None,
    "api_stale": False,
    "auto_mitigate": _AUTO_MITIGATE_ENABLED,
    "nodes": [],
    "load_balancing": {"rows": [], "verdict": {"state": "IDLE", "detail": "Collecting initial telemetry..."}},
    "threat_monitoring": {
        "status": "CLEAN",
        "alerts": [],
        "rogue_peers": [],
        "partitions": [],
        "threat_queues": [],
        "stalled_conns": [],
        "ddos_suspects": [],
        "blocked_ips": [],
        "mitigation_log": [],
        "thresholds": {
            "tcp_conns": DDOS_CONN_THRESHOLD,
            "syn_recv": DDOS_SYN_THRESHOLD,
            "amqp_conns": DDOS_AMQP_THRESHOLD,
        },
    },
}).encode()


def now_str() -> str:
    return datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")


def normalize_ip(raw_ip: str):
    if not raw_ip:
        return None
    cleaned = raw_ip.strip().strip("[]").split("%")[0]
    try:
        addr = ipaddress.ip_address(cleaned)
    except ValueError:
        return None
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped:
        addr = addr.ipv4_mapped
    return addr


def is_tailscale_or_local(raw_ip: str) -> bool:
    addr = normalize_ip(raw_ip)
    if not addr:
        return False
    return addr.is_loopback or (isinstance(addr, ipaddress.IPv4Address) and addr in TAILSCALE_NET)


def is_protected_ip(raw_ip: str, include_active_admins: bool = True) -> bool:
    addr = normalize_ip(raw_ip)
    if not addr:
        return True
    ip_str = str(addr)
    if addr.is_loopback or addr.is_unspecified or addr.is_multicast:
        return True
    if isinstance(addr, ipaddress.IPv4Address) and addr in TAILSCALE_NET:
        return True
    if ip_str in SAFELIST_IPS:
        return True
    if include_active_admins:
        with _STATE_LOCK:
            if ip_str in _ACTIVE_ADMIN_IPS:
                return True
    return False


def record_mitigation(msg: str):
    with _STATE_LOCK:
        _MITIGATION_LOG.appendleft(f"[{now_str()}] {LOCAL_HOST}: {msg}")


def run_cmd(args: list, timeout: int = 10):
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
        return proc.returncode == 0, (proc.stdout or "").strip(), (proc.stderr or "").strip()
    except Exception as exc:
        return False, "", str(exc)


def get_local_blocked_ips() -> list:
    ok, out, _ = run_cmd(["sudo", "-n", UFW_BIN, "status"], timeout=5)
    if not ok:
        return []
    blocked = []
    for line in out.splitlines():
        m = re.match(r"^Anywhere(?:\s+\(v6\))?\s+DENY(?:\s+IN)?\s+(\S+)", line.strip())
        if m:
            ip = m.group(1)
            if ip not in blocked:
                blocked.append(ip)
    return blocked


def block_ip_local(raw_ip: str, reason: str = "Auto DDoS mitigation") -> bool:
    addr = normalize_ip(raw_ip)
    if not addr:
        return False
    ip_str = str(addr)
    if is_protected_ip(ip_str, include_active_admins=True):
        return False
    ok, _, _ = run_cmd(["sudo", "-n", UFW_BIN, "prepend", "deny", "from", ip_str], timeout=8)
    if not ok:
        ok, _, _ = run_cmd(["sudo", "-n", UFW_BIN, "insert", "1", "deny", "from", ip_str], timeout=8)
    if ok:
        record_mitigation(f"LOCAL UFW BLOCK {ip_str} ({reason})")
    return ok


def check_tcp(ip: str, port: int, timeout: float = TCP_TIMEOUT):
    start = time.monotonic()
    try:
        with socket.create_connection((ip, port), timeout=timeout):
            return True, int((time.monotonic() - start) * 1000)
    except OSError:
        return False, None


def _ordered_rmq_targets():
    targets = [_LAST_GOOD_API, (LOCAL_HOST, "127.0.0.1")] + list(NODES)
    seen = set()
    ordered = []
    for host, ip in targets:
        if ip not in seen:
            seen.add(ip)
            ordered.append((host, ip))
    return ordered


def rmq_api_get(endpoint: str):
    global _LAST_GOOD_API
    token = base64.b64encode(f"{RMQ_USER}:{RMQ_PASS}".encode()).decode()
    headers = {"Authorization": f"Basic {token}"}
    last_err = "No RabbitMQ management API reachable"

    for host, ip in _ordered_rmq_targets():
        url = f"http://{ip}:15672/api/{endpoint}"
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=API_TIMEOUT) as resp:
                _LAST_GOOD_API = (host, ip)
                return json.loads(resp.read().decode()), host, None
        except urllib.error.HTTPError as exc:
            last_err = f"{host} HTTP {exc.code} (check RMQ_USER/RMQ_PASS)"
            if exc.code == 401:
                break
        except Exception as exc:
            last_err = f"{host}: {exc}"
    return None, None, last_err


def rmq_api_post(endpoint: str, payload: dict):
    global _LAST_GOOD_API
    token = base64.b64encode(f"{RMQ_USER}:{RMQ_PASS}".encode()).decode()
    headers = {
        "Authorization": f"Basic {token}",
        "Content-Type": "application/json",
    }
    data = json.dumps(payload).encode()
    last_err = "No RabbitMQ management API reachable"

    for host, ip in _ordered_rmq_targets():
        url = f"http://{ip}:15672/api/{endpoint}"
        req = urllib.request.Request(url, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=API_TIMEOUT) as resp:
                _LAST_GOOD_API = (host, ip)
                return json.loads(resp.read().decode()), host, None
        except urllib.error.HTTPError as exc:
            last_err = f"{host} HTTP {exc.code} (check RMQ_USER/RMQ_PASS)"
            if exc.code == 401:
                break
        except Exception as exc:
            last_err = f"{host}: {exc}"
    return None, None, last_err


def publish_rmq_command(target_host: str, command: dict) -> dict:
    action = command.get("action", "")
    # 15s TTL for reboots so offline VMs never execute stale reboots; 5m for pulls/blocks
    ttl_ms = "15000" if action == "reboot" else "300000"
    queue_name = f"agent_{target_host}"

    body = {
        "properties": {
            "content_type": "application/json",
            "delivery_mode": 2,
            "expiration": ttl_ms,
        },
        "routing_key": queue_name,
        "payload": json.dumps(command),
        "payload_encoding": "string",
    }
    res, broker, err = rmq_api_post("exchanges/%2F/amq.default/publish", body)
    if err:
        return {"ok": False, "host": target_host, "error": f"RabbitMQ publish failed: {err}"}
    if not (res and res.get("routed")):
        return {"ok": False, "host": target_host, "error": f"Queue '{queue_name}' not found (is rmq_agent running?)"}

    record_mitigation(f"RMQ -> {queue_name}: {action} (via {broker})")
    return {"ok": True, "host": target_host, "detail": f"Queued '{action}' to {queue_name} via {broker}"}


def broadcast_rmq_block(ip_str: str, reason: str):
    cmd = {
        "action": "block_ip",
        "ip": ip_str,
        "reason": reason,
        "issued_by": LOCAL_HOST,
        "issued_at": now_str(),
    }
    for host, _ in NODES:
        publish_rmq_command(host, cmd)


def forward_peer_request(host: str, path: str, method: str = "GET", payload: dict = None, timeout: float = 5.0):
    ip = NODE_MAP.get(host)
    if not ip:
        return {"ok": False, "host": host, "error": f"Unknown host: {host}"}
    url = f"http://{ip}:{WEB_PORT}{path}"
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode())
    except Exception as exc:
        return {"ok": False, "host": host, "error": str(exc)}


def scan_local_ddos() -> dict:
    """Inspect active TCP and SYN-RECV sockets per remote IP to spot flood patterns."""
    ok, out, _ = run_cmd(["ss", "-tnH"], timeout=4)
    total_by_ip = collections.Counter()
    syn_by_ip = collections.Counter()
    ports_by_ip = collections.defaultdict(set)

    if ok:
        for line in out.splitlines():
            parts = line.split()
            if len(parts) < 5:
                continue
            state, local_ep, peer_ep = parts[0], parts[3], parts[4]
            if ":" not in peer_ep:
                continue
            addr = normalize_ip(peer_ep.rsplit(":", 1)[0])
            if not addr:
                continue
            ip_str = str(addr)
            total_by_ip[ip_str] += 1
            if state == "SYN-RECV":
                syn_by_ip[ip_str] += 1
            if ":" in local_ep:
                ports_by_ip[ip_str].add(local_ep.rsplit(":", 1)[1])

    suspects = []
    blocked_now = set(get_local_blocked_ips())
    with _STATE_LOCK:
        auto_on = _AUTO_MITIGATE_ENABLED

    for ip_str, count in total_by_ip.items():
        syn_cnt = syn_by_ip[ip_str]
        if is_tailscale_or_local(ip_str):
            continue
        reasons = []
        if syn_cnt >= DDOS_SYN_THRESHOLD:
            reasons.append(f"SYN flood ({syn_cnt} SYN-RECV)")
        if count >= DDOS_CONN_THRESHOLD:
            reasons.append(f"TCP flood ({count} sockets)")
        if not reasons:
            continue

        reason_str = ", ".join(reasons)
        protected = is_protected_ip(ip_str, include_active_admins=True)
        auto_blocked = ip_str in blocked_now
        if auto_on and not protected and not auto_blocked:
            if block_ip_local(ip_str, reason=f"Auto-mitigated DDoS: {reason_str}"):
                auto_blocked = True
                blocked_now.add(ip_str)
            broadcast_rmq_block(ip_str, f"Auto-mitigated DDoS on {LOCAL_HOST}: {reason_str}")

        suspects.append({
            "ip": ip_str,
            "node": LOCAL_HOST,
            "tcp_conns": count,
            "syn_recv": syn_cnt,
            "target_ports": sorted(ports_by_ip[ip_str])[:6],
            "reason": reason_str,
            "protected": protected,
            "blocked": auto_blocked,
        })

    return {
        "host": LOCAL_HOST,
        "ddos_suspects": suspects,
        "blocked_ips": sorted(blocked_now),
        "auto_mitigate": auto_on,
    }


def collect_telemetry() -> dict:
    # 1. Parallel TCP probes + peer local security summaries
    port_state = {h: {} for h, _ in NODES}
    node_rtt = {h: None for h, _ in NODES}
    local_sec = scan_local_ddos()
    peer_sec_results = [local_sec]

    with concurrent.futures.ThreadPoolExecutor(max_workers=30) as pool:
        port_futs = {
            pool.submit(check_tcp, ip, port): (host, port)
            for host, ip in NODES
            for port in PORTS_TO_CHECK
        }
        sec_futs = {
            pool.submit(forward_peer_request, host, "/api/local_security", "GET", None, 2.5): host
            for host, _ in NODES
            if host != LOCAL_HOST
        }

        for fut in concurrent.futures.as_completed(port_futs):
            host, port = port_futs[fut]
            ok, rtt_ms = fut.result()
            key = (host, port)
            if ok:
                _PORT_MISSES[key] = 0
                _PORT_WAS_UP[key] = True
                port_state[host][str(port)] = "SLOW" if (rtt_ms is not None and rtt_ms >= SLOW_MS) else "OPEN"
                if rtt_ms is not None and (node_rtt[host] is None or rtt_ms < node_rtt[host]):
                    node_rtt[host] = rtt_ms
            else:
                _PORT_MISSES[key] += 1
                if _PORT_WAS_UP[key] and _PORT_MISSES[key] < FAIL_THRESHOLD:
                    port_state[host][str(port)] = "RETRY"
                else:
                    _PORT_WAS_UP[key] = False
                    port_state[host][str(port)] = "CLOSED"

        for fut in concurrent.futures.as_completed(sec_futs):
            res = fut.result()
            if isinstance(res, dict) and "ddos_suspects" in res:
                peer_sec_results.append(res)

    # 2. RabbitMQ Management API with stale-cache fallback
    api_nodes, api_source, err_n = rmq_api_get("nodes")
    api_conns, _, err_c = rmq_api_get("connections")
    api_queues, _, err_q = rmq_api_get("queues")
    api_error = err_n or err_c or err_q
    api_stale = False

    now_mono = time.monotonic()
    if api_error is None:
        _LAST_API_CACHE.update({
            "ts": now_mono,
            "source": api_source,
            "nodes": api_nodes or [],
            "conns": api_conns or [],
            "queues": api_queues or [],
        })
    elif _LAST_API_CACHE["ts"] > 0 and (now_mono - _LAST_API_CACHE["ts"]) <= STALE_GRACE_SEC:
        api_stale = True
        api_source = f"{_LAST_API_CACHE['source']} (cached)"
        api_nodes = _LAST_API_CACHE["nodes"]
        api_conns = _LAST_API_CACHE["conns"]
        api_queues = _LAST_API_CACHE["queues"]
        age = int(now_mono - _LAST_API_CACHE["ts"])
        api_error = f"Slow/unreachable API — displaying cached data ({age}s old): {api_error}"

    api_nodes = api_nodes or []
    api_conns = api_conns or []
    api_queues = api_queues or []

    running_nodes = {n.get("name"): n for n in api_nodes}
    queue_by_name = {q.get("name"): q for q in api_queues}

    # 3. Node health & Mnesia membership
    nodes_out = []
    joined_count = 0
    partitions = []
    slow_nodes = []

    for host, ip in NODES:
        rname = f"rabbit@{host}"
        info = running_nodes.get(rname)
        if info and info.get("running"):
            mnesia = "JOINED"
            joined_count += 1
        elif info:
            mnesia = "STOPPED"
        else:
            mnesia = "ISOLATED"

        node_parts = (info or {}).get("partitions") or []
        if node_parts:
            partitions.append({"node": rname, "partitioned_from": node_parts})

        agent_q = queue_by_name.get(f"agent_{host}")
        agent_online = bool(agent_q and (agent_q.get("consumers") or 0) > 0)

        rtt = node_rtt[host]
        if rtt is not None and rtt >= SLOW_MS:
            slow_nodes.append(f"{host} ({rtt}ms)")

        nodes_out.append({
            "host": host,
            "ip": ip,
            "mnesia": mnesia,
            "rtt_ms": rtt,
            "ports": port_state[host],
            "agent_online": agent_online,
            "mem_mb": round(((info or {}).get("mem_used") or 0) / (1024 * 1024), 1),
        })

    # 4. Load balancing verification
    total_conns = len(api_conns)
    lb_rows = []
    active_conn_nodes = 0
    max_share = 0.0

    for host, _ in NODES:
        rname = f"rabbit@{host}"
        node_conns = sum(1 for c in api_conns if c.get("node") == rname)
        share_pct = round((node_conns * 100) / total_conns, 1) if total_conns else 0.0
        if node_conns > 0:
            active_conn_nodes += 1
        if share_pct > max_share:
            max_share = share_pct

        leaders = 0
        consumers = 0
        backlog = 0
        for q in api_queues:
            owner = q.get("leader") or q.get("node") or ""
            if owner == rname:
                leaders += 1
                consumers += int(q.get("consumers") or 0)
                backlog += int(q.get("messages") or 0)

        lb_rows.append({
            "host": host,
            "conns": node_conns,
            "share_pct": share_pct,
            "leaders": leaders,
            "consumers": consumers,
            "backlog": backlog,
        })

    if total_conns == 0:
        lb_verdict = {"state": "IDLE", "detail": f"0 active AMQP connections across {joined_count} joined nodes"}
    elif active_conn_nodes <= 1 and joined_count > 1:
        lb_verdict = {"state": "SKEWED", "detail": f"100% of {total_conns} connections pinned to 1 node"}
    elif max_share > 60 and joined_count > 1:
        lb_verdict = {"state": "UNEVEN", "detail": f"Heaviest node holds {max_share}% of {total_conns} connections"}
    else:
        lb_verdict = {"state": "BALANCED", "detail": f"{total_conns} connections across {active_conn_nodes}/{joined_count} joined nodes"}

    # 5. Threat Monitoring & DDoS Aggregation
    rogue_peers = []
    stalled_conns = []
    amqp_by_ip = collections.Counter()

    for c in api_conns:
        peer = c.get("peer_host", "")
        addr = normalize_ip(peer)
        if addr:
            amqp_by_ip[str(addr)] += 1
        if not is_tailscale_or_local(peer):
            rogue_peers.append({
                "ip": str(addr) if addr else peer,
                "peer": f"{peer}:{c.get('peer_port', '')}",
                "node": c.get("node", ""),
                "user": c.get("user", ""),
            })
        if c.get("state") in ("starting", "tuning", "opening", "blocked", "blocking"):
            stalled_conns.append({
                "peer": peer,
                "node": c.get("node", ""),
                "state": c.get("state", ""),
            })

    ddos_suspects = []
    blocked_map = collections.defaultdict(list)
    for sec in peer_sec_results:
        host = sec.get("host", "?")
        ddos_suspects.extend(sec.get("ddos_suspects") or [])
        for bip in sec.get("blocked_ips") or []:
            blocked_map[bip].append(host)

    with _STATE_LOCK:
        auto_on = _AUTO_MITIGATE_ENABLED

    for ip_str, cnt in amqp_by_ip.items():
        if is_tailscale_or_local(ip_str) or cnt < DDOS_AMQP_THRESHOLD:
            continue
        protected = is_protected_ip(ip_str, include_active_admins=True)
        already_blocked = ip_str in blocked_map
        if auto_on and not protected and not already_blocked:
            broadcast_rmq_block(ip_str, f"Auto-mitigated AMQP flood ({cnt} conns)")
            already_blocked = True
            blocked_map[ip_str].append(LOCAL_HOST)
        ddos_suspects.append({
            "ip": ip_str,
            "node": "RabbitMQ Cluster",
            "tcp_conns": cnt,
            "syn_recv": 0,
            "target_ports": ["5672"],
            "reason": f"AMQP connection flood ({cnt} conns)",
            "protected": protected,
            "blocked": already_blocked,
        })

    blocked_ips = [{"ip": ip, "nodes": sorted(set(hosts))} for ip, hosts in sorted(blocked_map.items())]

    threat_queues = []
    for q in api_queues:
        qname = q.get("name", "")
        if "threat" in qname.lower():
            threat_queues.append({
                "name": qname,
                "messages": int(q.get("messages") or 0),
                "consumers": int(q.get("consumers") or 0),
                "node": q.get("leader") or q.get("node") or "",
            })

    alerts = []
    if ddos_suspects:
        active_unblocked = [s for s in ddos_suspects if not s["blocked"]]
        if active_unblocked:
            alerts.append(f"CRITICAL DDOS ALERT: {len(active_unblocked)} unmitigated flood source(s) detected")
        else:
            alerts.append(f"DDOS MITIGATED: {len(ddos_suspects)} flood source(s) currently blocked by UFW")
    if rogue_peers:
        alerts.append(f"CRITICAL: {len(rogue_peers)} non-Tailscale AMQP connection(s) detected")
    if partitions:
        alerts.append(f"CRITICAL: Network partition active on {len(partitions)} node(s)")
    if slow_nodes:
        alerts.append(f"DEGRADED LINK: High Tailscale latency on {', '.join(slow_nodes)}")
    for tq in threat_queues:
        if tq["consumers"] == 0:
            alerts.append(f"WARNING: Threat queue '{tq['name']}' has 0 active consumers ({tq['messages']} queued)")
    if stalled_conns:
        alerts.append(f"WARNING: {len(stalled_conns)} connection(s) stuck in handshake or blocked state")
    if joined_count < len(NODES) and not api_error:
        alerts.append(f"WARNING: Only {joined_count}/{len(NODES)} nodes joined in Mnesia cluster")

    with _STATE_LOCK:
        log_copy = list(_MITIGATION_LOG)

    return {
        "served_by": LOCAL_HOST,
        "web_port": WEB_PORT,
        "timestamp": now_str(),
        "api_source": api_source,
        "api_error": api_error,
        "api_stale": api_stale,
        "auto_mitigate": auto_on,
        "nodes": nodes_out,
        "load_balancing": {"rows": lb_rows, "verdict": lb_verdict},
        "threat_monitoring": {
            "status": "ALERT" if alerts else "CLEAN",
            "alerts": alerts,
            "rogue_peers": rogue_peers,
            "partitions": partitions,
            "threat_queues": threat_queues,
            "stalled_conns": stalled_conns,
            "ddos_suspects": ddos_suspects,
            "blocked_ips": blocked_ips,
            "mitigation_log": log_copy,
            "thresholds": {
                "tcp_conns": DDOS_CONN_THRESHOLD,
                "syn_recv": DDOS_SYN_THRESHOLD,
                "amqp_conns": DDOS_AMQP_THRESHOLD,
            },
        },
    }


def dispatch_action(body: dict) -> dict:
    global _AUTO_MITIGATE_ENABLED
    action = body.get("action", "")
    target = body.get("target", LOCAL_HOST)

    if action == "set_auto_mitigate":
        enabled = bool(body.get("enabled", False))
        with _STATE_LOCK:
            _AUTO_MITIGATE_ENABLED = enabled
        record_mitigation(f"Auto-Mitigate DDoS set to {'ON' if enabled else 'OFF'}")
        results = [{"ok": True, "host": LOCAL_HOST, "detail": f"auto_mitigate={'ON' if enabled else 'OFF'}"}]
        if target == "ALL":
            peers = [h for h, _ in NODES if h != LOCAL_HOST]
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                futs = {
                    pool.submit(
                        forward_peer_request, h, "/api/action", "POST",
                        {"action": "set_auto_mitigate", "target": h, "enabled": enabled}, 4.0
                    ): h for h in peers
                }
                for fut in concurrent.futures.as_completed(futs):
                    res = fut.result()
                    if isinstance(res, dict) and "results" in res:
                        results.extend(res["results"])
                    else:
                        results.append(res)
        results.sort(key=lambda r: r.get("host", ""))
        return {"ok": all(r.get("ok") for r in results), "results": results}

    if action not in ("reboot", "git_pull", "block_ip", "unblock_ip"):
        return {"ok": False, "results": [{"ok": False, "host": LOCAL_HOST, "error": f"Unknown action: {action}"}]}

    if action == "block_ip":
        raw_ip = body.get("ip", "")
        if is_protected_ip(raw_ip, include_active_admins=False):
            return {"ok": False, "results": [{"ok": False, "host": LOCAL_HOST, "error": f"Refused to block protected IP {raw_ip}"}]}

    # Publish to peer queues first and LOCAL_HOST last so self-reboot/restart does not interrupt dispatch
    if target == "ALL":
        targets = [h for h, _ in NODES if h != LOCAL_HOST] + [LOCAL_HOST]
    else:
        targets = [target]

    cmd = {
        "action": action,
        "ip": body.get("ip", ""),
        "reason": body.get("reason", "ARMS Portal RabbitMQ command"),
        "restart_services": bool(body.get("restart_services", True)),
        "issued_by": LOCAL_HOST,
        "issued_at": now_str(),
    }
    results = [publish_rmq_command(h, cmd) for h in targets]
    return {"ok": all(r.get("ok") for r in results), "results": results}


def background_poller():
    global _CACHE_BYTES
    while True:
        try:
            payload = json.dumps(collect_telemetry()).encode()
            with _CACHE_LOCK:
                _CACHE_BYTES = payload
        except Exception:
            pass
        time.sleep(POLL_INTERVAL)


HTML_PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>ARMS Infrastructure Portal</title>
<style>
  body { font-family: system-ui, -apple-system, sans-serif; background: #0f172a; color: #e2e8f0; margin: 0; padding: 20px; }
  h1 { margin: 0 0 6px; font-size: 1.35rem; color: #38bdf8; }
  .meta { color: #94a3b8; font-size: 0.85rem; margin-bottom: 12px; display: flex; gap: 14px; align-items: center; flex-wrap: wrap; }
  .hosts { margin-bottom: 14px; display: flex; gap: 8px; flex-wrap: wrap; align-items: center; font-size: 0.82rem; }
  .hosts a { color: #93c5fd; text-decoration: none; background: #1e293b; border: 1px solid #334155; padding: 4px 10px; border-radius: 6px; }
  .hosts a.active { background: #0284c7; color: #fff; border-color: #38bdf8; font-weight: 700; }
  .controls { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 12px 16px; margin-bottom: 16px; display: flex; gap: 12px; align-items: center; flex-wrap: wrap; }
  .controls input[type="text"] { background: #0f172a; border: 1px solid #475569; color: #f8fafc; border-radius: 6px; padding: 6px 10px; font-size: 0.85rem; }
  .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 16px; margin-bottom: 18px; }
  .card h2 { margin: 0 0 12px; font-size: 1rem; color: #f8fafc; display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap; }
  table { width: 100%; border-collapse: collapse; font-size: 0.88rem; }
  th, td { padding: 8px 9px; text-align: left; border-bottom: 1px solid #334155; }
  th { color: #94a3b8; font-weight: 600; }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 0.76rem; font-weight: 700; }
  .ok { background: #064e3b; color: #34d399; }
  .warn { background: #78350f; color: #fbbf24; }
  .err { background: #7f1d1d; color: #f87171; }
  .bar-bg { background: #0f172a; border-radius: 6px; height: 10px; width: 110px; display: inline-block; vertical-align: middle; margin-right: 6px; overflow: hidden; }
  .bar-fill { background: #38bdf8; height: 100%; }
  button { background: #0284c7; color: #fff; border: none; border-radius: 6px; padding: 5px 11px; cursor: pointer; font-weight: 600; font-size: 0.82rem; }
  button:hover { background: #0369a1; }
  button.danger { background: #b91c1c; }
  button.danger:hover { background: #991b1b; }
  button.warn-btn { background: #b45309; }
  button.warn-btn:hover { background: #92400e; }
  button.ghost { background: #334155; }
  button.ghost:hover { background: #475569; }
  ul { margin: 6px 0 0; padding-left: 20px; }
  li { margin: 4px 0; }
  .banner { padding: 10px 14px; border-radius: 8px; margin-bottom: 14px; font-weight: 600; font-size: 0.9rem; }
  .logbox { background: #0f172a; border: 1px solid #334155; border-radius: 8px; padding: 10px; font-family: ui-monospace, monospace; font-size: 0.8rem; max-height: 150px; overflow-y: auto; white-space: pre-wrap; color: #cbd5e1; margin-top: 10px; }
  .btn-row { display: flex; gap: 6px; flex-wrap: wrap; }
</style>
</head>
<body>
  <h1>ARMS Infrastructure Portal</h1>
  <div class="meta">
    <span id="served">Served by: ...</span>
    <span id="src">API Source: ...</span>
    <span id="ts">Loading...</span>
    <button onclick="refresh()">Refresh Now</button>
  </div>
  <div class="hosts" id="hostLinks"></div>

  <div class="controls">
    <button onclick="forceGitPull('ALL')">Force Git Pull (All 6 VMs)</button>
    <button id="autoMitBtn" class="ghost" onclick="toggleAutoMitigate()">Auto-Mitigate DDoS: ...</button>
    <span style="margin-left:auto;display:flex;gap:6px;align-items:center;">
      <input id="manualBlockIp" type="text" placeholder="Manual block IP (e.g. 1.2.3.4)" style="width:190px;" />
      <button class="danger" onclick="manualBlock()">Block IP (All VMs)</button>
    </span>
  </div>
  <div id="actionOut" class="logbox" style="display:none;margin-bottom:14px;"></div>
  <div id="apiErr" class="banner" style="display:none;"></div>

  <div class="card">
    <h2>1. Cluster Node, Port Topology &amp; Remote Controls</h2>
    <table>
      <thead><tr><th>Node</th><th>Tailscale IP</th><th>Latency</th><th>Mnesia</th><th>4369</th><th>5672</th><th>15672</th><th>25672</th><th>Agent Q</th><th>RAM</th><th>Actions (via RMQ)</th></tr></thead>
      <tbody id="nodesBody"></tbody>
    </table>
  </div>

  <div class="card">
    <h2>2. RabbitMQ Load Balancing Verification <span id="lbBadge" class="badge"></span></h2>
    <div id="lbDetail" style="margin-bottom:10px;color:#cbd5e1;font-size:0.9rem;"></div>
    <table>
      <thead><tr><th>Node</th><th>Connections</th><th>Share</th><th>Queue Leaders</th><th>Consumers</th><th>Backlog Msgs</th></tr></thead>
      <tbody id="lbBody"></tbody>
    </table>
  </div>

  <div class="card">
    <h2>3. Cluster-Wide Threat Monitoring &amp; DDoS Mitigation <span id="tmBadge" class="badge"></span></h2>
    <div id="tmContent"></div>
  </div>

<script>
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const badge = (text, cls) => `<span class="badge ${cls}">${esc(text)}</span>`;
const portBadge = st => badge(st, st === 'OPEN' ? 'ok' : (st === 'SLOW' || st === 'RETRY' ? 'warn' : 'err'));
let consecutiveFails = 0;
let knownNodes = [];
let inFlight = false;
let currentAutoMitigate = false;
let lastSuspects = [];

function showActionLog(title, data) {
  const box = document.getElementById('actionOut');
  box.style.display = 'block';
  const lines = [title];
  if (data && Array.isArray(data.results)) {
    for (const r of data.results) {
      lines.push(`  [${r.ok ? 'OK' : 'ERR'}] ${r.host || '?'}: ${r.ok ? (r.detail || 'Success') : (r.error || 'Failed')}`);
    }
  } else if (data && data.error) {
    lines.push(`  [ERR] ${data.error}`);
  }
  box.textContent = lines.join('\n');
}

async function sendAction(payload, label) {
  showActionLog(`Running: ${label}...`, null);
  try {
    const res = await fetch('/api/action', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const data = await res.json();
    showActionLog(`Result: ${label}`, data);
    setTimeout(refresh, 1500);
  } catch (e) {
    showActionLog(`Failed: ${label}`, { error: String(e) });
  }
}

function rebootVm(host) {
  if (!confirm(`Queue remote REBOOT via RabbitMQ for VM "${host}" now?`)) return;
  sendAction({ action: 'reboot', target: host }, `Reboot ${host}`);
}

function forceGitPull(target) {
  const msg = target === 'ALL'
    ? 'Queue force git pull (reset --hard) and service restart via RabbitMQ on ALL 6 VMs?'
    : `Queue force git pull (reset --hard) and service restart via RabbitMQ on "${target}"?`;
  if (!confirm(msg)) return;
  sendAction({ action: 'git_pull', target, restart_services: true }, `Force Git Pull (${target})`);
}

function blockIp(ip, target = 'ALL', reason = 'DDoS mitigation from ARMS Portal') {
  if (!confirm(`Queue UFW block for ${ip} via RabbitMQ on ${target}?`)) return;
  sendAction({ action: 'block_ip', target, ip, reason }, `Block ${ip} on ${target}`);
}

function unblockIp(ip) {
  if (!confirm(`Queue UFW unblock for ${ip} via RabbitMQ across ALL 6 VMs?`)) return;
  sendAction({ action: 'unblock_ip', target: 'ALL', ip }, `Unblock ${ip} on ALL VMs`);
}

function manualBlock() {
  const ip = document.getElementById('manualBlockIp').value.trim();
  if (!ip) return;
  blockIp(ip, 'ALL', 'Manual IP block');
  document.getElementById('manualBlockIp').value = '';
}

function mitigateAllSuspects() {
  const ips = [...new Set(lastSuspects.filter(s => !s.blocked && !s.protected).map(s => s.ip))];
  if (!ips.length) { alert('No unblocked, non-protected DDoS suspect IPs to mitigate.'); return; }
  if (!confirm(`Block ${ips.length} suspect IP(s) across ALL 6 VMs via RabbitMQ?\n${ips.join(', ')}`)) return;
  ips.forEach(ip => sendAction({ action: 'block_ip', target: 'ALL', ip, reason: 'Batch DDoS mitigation' }, `Block ${ip} on ALL`));
}

function toggleAutoMitigate() {
  const next = !currentAutoMitigate;
  if (!confirm(`Turn Auto-Mitigate DDoS ${next ? 'ON' : 'OFF'} across all 6 VMs?`)) return;
  sendAction({ action: 'set_auto_mitigate', target: 'ALL', enabled: next }, `Set Auto-Mitigate ${next ? 'ON' : 'OFF'}`);
}

function mirrorUrl(n, port) {
  const usingIp = /^\d+\.\d+\.\d+\.\d+$/.test(window.location.hostname);
  return `http://${usingIp ? n.ip : n.host}:${port || 8080}`;
}

async function failoverToPeer() {
  const peers = knownNodes.filter(n => window.location.hostname !== n.ip && window.location.hostname !== n.host);
  if (!peers.length) return;
  try {
    const winner = await Promise.any(peers.map(async n => {
      const url = mirrorUrl(n, n.port);
      const ctrl = new AbortController();
      const t = setTimeout(() => ctrl.abort(), 6000);
      try {
        const r = await fetch(`${url}/api/status`, { signal: ctrl.signal });
        if (!r.ok) throw new Error();
        return url;
      } finally { clearTimeout(t); }
    }));
    window.location.href = winner;
  } catch (_) {}
}

async function refresh() {
  if (inFlight) return;
  inFlight = true;
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 8000);
  try {
    const res = await fetch('/api/status', { signal: ctrl.signal });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const d = await res.json();
    consecutiveFails = 0;

    currentAutoMitigate = !!d.auto_mitigate;
    const autoBtn = document.getElementById('autoMitBtn');
    autoBtn.textContent = 'Auto-Mitigate DDoS: ' + (currentAutoMitigate ? 'ON' : 'OFF');
    autoBtn.className = currentAutoMitigate ? 'warn-btn' : 'ghost';

    knownNodes = d.nodes.map(n => ({ host: n.host, ip: n.ip, port: d.web_port }));
    document.getElementById('served').textContent = 'Served by: ' + d.served_by;
    document.getElementById('src').textContent = d.api_source ? ('API Source: ' + d.api_source) : 'API Source: None';
    document.getElementById('ts').textContent = 'Updated: ' + d.timestamp;

    document.getElementById('hostLinks').innerHTML =
      '<span style="color:#94a3b8;">Failover Mirrors:</span>' +
      d.nodes.map(n => `<a href="${esc(mirrorUrl(n, d.web_port))}" class="${n.host === d.served_by ? 'active' : ''}">${esc(n.host)}</a>`).join('');

    const errBox = document.getElementById('apiErr');
    if (d.api_error) {
      errBox.style.display = 'block';
      errBox.className = 'banner ' + (d.api_stale ? 'warn' : 'err');
      errBox.textContent = d.api_error;
    } else {
      errBox.style.display = 'none';
    }

    document.getElementById('nodesBody').innerHTML = d.nodes.map(n => {
      const rttLabel = n.rtt_ms === null ? badge('TIMEOUT', 'err') : badge(n.rtt_ms + ' ms', n.rtt_ms >= 400 ? 'warn' : 'ok');
      return `<tr>
        <td><strong>${esc(n.host)}</strong></td>
        <td>${esc(n.ip)}</td>
        <td>${rttLabel}</td>
        <td>${badge(n.mnesia, n.mnesia === 'JOINED' ? 'ok' : 'err')}</td>
        <td>${portBadge(n.ports['4369'])}</td>
        <td>${portBadge(n.ports['5672'])}</td>
        <td>${portBadge(n.ports['15672'])}</td>
        <td>${portBadge(n.ports['25672'])}</td>
        <td>${badge(n.agent_online ? 'ONLINE' : 'OFFLINE', n.agent_online ? 'ok' : 'warn')}</td>
        <td>${esc(n.mem_mb)} MB</td>
        <td class="btn-row">
          <button onclick="forceGitPull('${esc(n.host)}')">Git Pull</button>
          <button class="danger" onclick="rebootVm('${esc(n.host)}')">Reboot</button>
        </td>
      </tr>`;
    }).join('');

    const lb = d.load_balancing;
    const lbCls = lb.verdict.state === 'BALANCED' ? 'ok' : (lb.verdict.state === 'SKEWED' ? 'err' : 'warn');
    const lbBadge = document.getElementById('lbBadge');
    lbBadge.className = 'badge ' + lbCls;
    lbBadge.textContent = lb.verdict.state;
    document.getElementById('lbDetail').textContent = lb.verdict.detail;
    document.getElementById('lbBody').innerHTML = lb.rows.map(r => `
      <tr>
        <td><strong>${esc(r.host)}</strong></td>
        <td>${esc(r.conns)}</td>
        <td><span class="bar-bg"><span class="bar-fill" style="width:${r.share_pct}%"></span></span>${esc(r.share_pct)}%</td>
        <td>${esc(r.leaders)}</td>
        <td>${esc(r.consumers)}</td>
        <td>${esc(r.backlog)}</td>
      </tr>`).join('');

    const tm = d.threat_monitoring;
    lastSuspects = tm.ddos_suspects || [];
    const tmBadge = document.getElementById('tmBadge');
    tmBadge.className = 'badge ' + (tm.status === 'CLEAN' ? 'ok' : 'err');
    tmBadge.textContent = tm.status;

    let html = '';
    if (tm.alerts.length) {
      html += '<div class="banner err">Active Warnings:<ul>' + tm.alerts.map(a => `<li>${esc(a)}</li>`).join('') + '</ul></div>';
    } else {
      html += '<div class="banner ok">Perimeter clean: No DDoS flood patterns, no non-Tailscale AMQP peers, no partitions.</div>';
    }

    const th = tm.thresholds || {};
    html += `<p style="color:#94a3b8;font-size:0.82rem;">DDoS Trigger Thresholds per IP — TCP Sockets: ${esc(th.tcp_conns)}, SYN-RECV: ${esc(th.syn_recv)}, AMQP Conns: ${esc(th.amqp_conns)}</p>`;

    html += '<div style="display:flex;justify-content:space-between;align-items:center;margin-top:10px;"><strong>Suspected DDoS / Flood Sources:</strong>';
    if (lastSuspects.some(s => !s.blocked && !s.protected)) {
      html += '<button class="danger" onclick="mitigateAllSuspects()">Mitigate All Unblocked Suspects</button>';
    }
    html += '</div>';

    if (lastSuspects.length) {
      html += '<table><thead><tr><th>Source IP</th><th>Detected On</th><th>Sockets / SYN</th><th>Reason</th><th>Status</th><th>Action</th></tr></thead><tbody>' +
        lastSuspects.map(s => {
          const stBadge = s.blocked ? badge('BLOCKED', 'ok') : (s.protected ? badge('PROTECTED', 'warn') : badge('ATTACKING', 'err'));
          const actBtn = s.protected
            ? '<span style="color:#94a3b8;">Safelisted</span>'
            : (s.blocked
                ? `<button class="ghost" onclick="unblockIp('${esc(s.ip)}')">Unblock</button>`
                : `<button class="danger" onclick="blockIp('${esc(s.ip)}', 'ALL', '${esc(s.reason)}')">Block (All VMs)</button>`);
          return `<tr>
            <td><strong>${esc(s.ip)}</strong></td>
            <td>${esc(s.node)}</td>
            <td>${esc(s.tcp_conns)} / ${esc(s.syn_recv)}</td>
            <td>${esc(s.reason)}</td>
            <td>${stBadge}</td>
            <td>${actBtn}</td>
          </tr>`;
        }).join('') + '</tbody></table>';
    } else {
      html += '<p style="color:#94a3b8;font-size:0.86rem;">No flood patterns detected across the cluster.</p>';
    }

    if (tm.rogue_peers.length) {
      html += '<p style="margin-top:14px;"><strong>Non-Tailscale AMQP Connections:</strong></p><ul>' +
        tm.rogue_peers.map(p =>
          `<li>${esc(p.peer)} on ${esc(p.node)} (user: ${esc(p.user)}) <button class="danger" style="margin-left:8px;" onclick="blockIp('${esc(p.ip)}', 'ALL', 'Rogue AMQP peer')">Block IP</button></li>`
        ).join('') + '</ul>';
    }

    html += '<p style="margin-top:14px;"><strong>Active UFW Mitigated IPs:</strong></p>';
    if (tm.blocked_ips && tm.blocked_ips.length) {
      html += '<ul>' + tm.blocked_ips.map(b =>
        `<li><strong>${esc(b.ip)}</strong> — blocked on: ${esc(b.nodes.join(', '))} <button class="ghost" style="margin-left:8px;" onclick="unblockIp('${esc(b.ip)}')">Unblock All</button></li>`
      ).join('') + '</ul>';
    } else {
      html += '<p style="color:#94a3b8;font-size:0.86rem;">No IPs currently blocked by UFW.</p>';
    }

    html += '<p style="margin-top:14px;"><strong>Threat Queues:</strong></p>';
    if (tm.threat_queues.length) {
      html += '<ul>' + tm.threat_queues.map(q =>
        `<li><strong>${esc(q.name)}</strong> (${esc(q.node)}) — Messages: ${esc(q.messages)}, Consumers: ${esc(q.consumers)}</li>`
      ).join('') + '</ul>';
    } else {
      html += '<p style="color:#94a3b8;font-size:0.86rem;">No queues matching "threat" are currently declared.</p>';
    }

    if (tm.mitigation_log && tm.mitigation_log.length) {
      html += '<p style="margin-top:14px;"><strong>Recent Control &amp; Mitigation Log (Served VM):</strong></p>' +
        `<div class="logbox">${esc(tm.mitigation_log.join('\n'))}</div>`;
    }

    document.getElementById('tmContent').innerHTML = html;
  } catch (e) {
    consecutiveFails++;
    const errBox = document.getElementById('apiErr');
    errBox.style.display = 'block';
    errBox.className = 'banner warn';
    errBox.textContent = `Slow or dropped response from current VM (${consecutiveFails}/4 before failover)...`;
    if (consecutiveFails >= 4) failoverToPeer();
  } finally {
    clearTimeout(timer);
    inFlight = false;
  }
}
refresh();
setInterval(refresh, 8000);
</script>
</body>
</html>
"""


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _send_json(self, code: int, obj: dict):
        payload = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _remember_admin(self):
        addr = normalize_ip(self.client_address[0])
        if addr:
            with _STATE_LOCK:
                _ACTIVE_ADMIN_IPS.add(str(addr))

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.end_headers()

    def do_GET(self):
        if self.path == "/api/status":
            self._remember_admin()
            with _CACHE_LOCK:
                payload = _CACHE_BYTES
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        elif self.path == "/api/local_security":
            self._send_json(200, scan_local_ddos())
        elif self.path in ("/", "/index.html"):
            self._remember_admin()
            payload = HTML_PAGE.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path != "/api/action":
            self._send_json(404, {"ok": False, "error": "Not found"})
            return
        self._remember_admin()
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(min(length, 65536)).decode()
            body = json.loads(raw) if raw else {}
        except Exception as exc:
            self._send_json(400, {"ok": False, "error": f"Invalid JSON: {exc}"})
            return
        self._send_json(200, dispatch_action(body))


if __name__ == "__main__":
    threading.Thread(target=background_poller, daemon=True).start()
    server = ThreadingHTTPServer((WEB_HOST, WEB_PORT), DashboardHandler)
    print(f"ARMS Infrastructure Portal ({LOCAL_HOST}) running at http://{WEB_HOST}:{WEB_PORT}")
    server.serve_forever()