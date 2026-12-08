# Starts, stops or checks every ARMS service across all VMs, over RabbitMQ (no SSH).
# Talks to Andres's rmq_agent.py, which listens on the queue "agent_<hostname>" on each VM.
#   service control:  plain text "action:service"   (for example "status:nginx")
#   code update:      JSON {"action": "git_pull"}    (same command the portal's Force Git Pull sends)
#
# Usage:
#   python3 compose.py status            check every service on every VM
#   python3 compose.py start | stop | restart
#   python3 compose.py deploy            zero-downtime rolling deploy: one node at a time,
#                                        git pull -> restart -> wait until healthy -> next node

import json
import os
import socket
import sys
import time
import urllib.request
import uuid
import pika

# Same broker list as rmq_agent.py: try each cluster node until one answers.
CLUSTER_HOSTS = ["ag2478-dev", "ag2478-test", "ag2478-prod", "aks55-dev-1", "ojo-dev", "jxo-dev"]

# VM hostname -> ARMS services on that VM (final topology, see the VM Role / Node Chart).
VMS = {
    "jxo-dev":     ["mariadb"],                     # Galera DB node 1 (Josue)
    "ag2478-test": ["mariadb", "arms-backend", "arms-review"],   # Galera DB node 2 + back end node 2 (Andres)
    "ojo-dev":     ["arms-backend", "arms-review", "arms-frontend"],  # back end node 1 + front end node 2 (Olu)
    "aks55-dev-1": ["arms-frontend", "nginx", "arms-backend", "arms-review"],  # front end 1 + load balancer :7812 + back end node 3 (Alexander)
    "ag2478-prod": ["arms-frontend", "nginx"],      # front end node 3 (backup) + standby load balancer (Andres)
}
RABBIT_NODES = ["ag2478-dev", "ag2478-test", "ag2478-prod", "ojo-dev", "jxo-dev"]

# Start the database first and the front end last; stop in the reverse order.
ORDER = ["mariadb", "rabbitmq-server", "arms-backend", "arms-review", "arms-frontend", "nginx"]

# Rolling deploy order: back end nodes first, then front end nodes, one VM at a time.
DEPLOY = [("ojo-dev", "arms-backend"), ("ojo-dev", "arms-review"),
          ("ag2478-test", "arms-backend"), ("ag2478-test", "arms-review"),
          ("aks55-dev-1", "arms-backend"), ("aks55-dev-1", "arms-review"),
          ("aks55-dev-1", "arms-frontend"), ("ojo-dev", "arms-frontend"), ("ag2478-prod", "arms-frontend")]
FRONTEND_PORT = int(os.getenv("FRONTEND_PORT", "8081"))

action = sys.argv[1] if len(sys.argv) > 1 else "status"
if action not in ("start", "stop", "restart", "status", "deploy"):
    sys.exit("Usage: python3 compose.py status|start|stop|restart|deploy")

user = os.getenv("RABBITMQ_USER", "repo_user")
password = os.getenv("RABBITMQ_PASS", "repo_pass")


def connect():
    for host in CLUSTER_HOSTS:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(
                host=host, credentials=pika.PlainCredentials(user, password),
                socket_timeout=3, blocked_connection_timeout=5))
            return host, conn
        except Exception:
            print(f"  (broker {host} not reachable, trying the next one)")
    sys.exit("No RabbitMQ cluster node is reachable.")


broker, connection = connect()
channel = connection.channel()
reply_queue = channel.queue_declare(queue="", exclusive=True).method.queue
answers = {}
channel.basic_consume(queue=reply_queue, auto_ack=True,
                      on_message_callback=lambda ch, m, props, body: answers.update({props.correlation_id: body.decode()}))


def ask_agent(vm, body, wait=15):
    # send one command to the agent on a VM and wait for its reply
    request_id = str(uuid.uuid4())
    channel.basic_publish(exchange="", routing_key=f"agent_{vm}", body=body,
                          properties=pika.BasicProperties(reply_to=reply_queue, correlation_id=request_id))
    deadline = time.time() + wait
    while request_id not in answers and time.time() < deadline:
        connection.process_data_events(time_limit=0.5)
    reply = answers.pop(request_id, None)
    if reply is None:
        return None
    try:
        return json.loads(reply)          # current agent answers JSON {"ok": ..., "detail": ...}
    except ValueError:                    # older agent answered "SUCCESS: ..." / "FAILED ..."
        return {"ok": reply.startswith("SUCCESS"), "detail": reply.strip().splitlines()[0][:60]}


def agent_online(vm):
    # is the rmq-agent on that VM connected right now? (0 consumers = VM is off, don't wait on it)
    try:
        ch = connection.channel()
        count = ch.queue_declare(queue=f"agent_{vm}", passive=True).method.consumer_count
        ch.close()
        return count > 0
    except Exception:
        return False


def frontend_healthy(vm):
    # frontend.py answers /health with {"node": ..., "status": "up"}
    try:
        with urllib.request.urlopen(f"http://{vm}:{FRONTEND_PORT}/health", timeout=3) as r:
            return json.loads(r.read()).get("status") == "up"
    except Exception:
        return False


def service_active(vm, service):
    reply = ask_agent(vm, f"status:{service}", wait=10)
    return bool(reply and reply.get("ok"))


print(f"ARMS composer: {action.upper()} via RabbitMQ broker {broker} (from {socket.gethostname()})")

if action == "deploy":
    print(f"{'STEP':<6}{'VM':<13}{'SERVICE':<15}RESULT")
    print("-" * 70)
    for step, (vm, service) in enumerate(DEPLOY, 1):
        if not agent_online(vm):
            print(f"{step:<6}{vm:<13}{service:<15}SKIPPED (VM offline)")
            continue
        pull = ask_agent(vm, json.dumps({"action": "git_pull", "restart_services": False}), wait=40)
        if not (pull and pull.get("ok")):
            sys.exit(f"{step:<6}{vm:<13}{service:<15}git pull FAILED: {pull} -- stopping so the other nodes keep serving")
        ask_agent(vm, f"restart:{service}", wait=45)
        healthy = False
        for _ in range(20):               # wait up to ~20 s for this node to come back
            healthy = frontend_healthy(vm) if service == "arms-frontend" else service_active(vm, service)
            if healthy:
                break
            time.sleep(1)
        print(f"{step:<6}{vm:<13}{service:<15}{pull.get('detail', 'pulled')[:30]} -> {'HEALTHY' if healthy else 'NOT HEALTHY'}")
        if not healthy:
            sys.exit("Stopping the rollout: this node did not come back, the remaining nodes are untouched.")
    print("Rolling deploy finished: every node updated one at a time, the site stayed up.")
    connection.close()
    sys.exit(0)

print(f"{'VM':<13}{'SERVICE':<17}RESULT")
print("-" * 60)

jobs = [(vm, svc) for vm, services in VMS.items() for svc in services]
if action == "status":
    jobs += [(vm, "rabbitmq-server") for vm in RABBIT_NODES]
jobs.sort(key=lambda j: ORDER.index(j[1]) if j[1] in ORDER else len(ORDER))
if action == "stop":
    jobs.reverse()

online = {vm: agent_online(vm) for vm in set(vm for vm, _ in jobs)}
for vm, service in jobs:
    if not online[vm]:
        print(f"{vm:<13}{service:<17}OFFLINE (VM / agent not connected)")
        continue
    reply = ask_agent(vm, f"{action}:{service}")
    if reply is None:
        result = "NO ANSWER (is rmq-agent running on that VM?)"
    elif action == "status":
        result = "active (running)" if reply.get("ok") else "INACTIVE / DOWN"
    else:
        result = "OK" if reply.get("ok") else str(reply.get("error") or reply.get("detail"))[:60]
    print(f"{vm:<13}{service:<17}{result}")

connection.close()
