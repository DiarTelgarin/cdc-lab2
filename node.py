"""One node of the replicated chat and key-value store, plus Chandy-Lamport snapshots."""
import json
import os
import queue
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

lock = threading.Lock()
lamport = 0
vc = {}                                         # vector clock: node -> counter
log = []                                        # messages we have shown
count = {}                                      # node -> how many of its messages are in log
pending = []                                    # messages waiting for an earlier one
received = set()                                # ids we already have
store = {}                                      # key -> list of versions
writes = {}                                     # key -> last counter this node used
outbox = {peer: queue.Queue() for peer in PEERS}
NAMES = [peer.split(":")[0] for peer in PEERS]  # e.g. ["node-b", "node-c"]
balance = 1000
snapshots = {}                                  # id -> what this node recorded


def sender(peer):
    """Send messages to one peer in order, retry until it answers."""
    while True:
        msg = outbox[peer].get()
        data = json.dumps(msg).encode()
        while True:
            try:
                req = urllib.request.Request(
                    f"http://{peer}/internal", data=data,
                    headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=1) as resp:
                    resp.read()
                break
            except Exception:
                time.sleep(0.2)


def broadcast(msg):
    for q in outbox.values():
        q.put(msg)


# ---------- chat ----------

def show(msg):
    log.append(msg)
    count[msg["from"]] = count.get(msg["from"], 0) + 1


def say(text):
    global lamport
    with lock:
        lamport += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        msg = {"id": uuid.uuid4().hex, "text": text, "from": NODE_ID,
               "lamport": lamport, "vc": dict(vc),
               "seen": dict(count)}             # what we had before this message
        received.add(msg["id"])
        show(msg)
        broadcast(msg)


def ready(msg):
    return all(count.get(node, 0) >= n for node, n in msg["seen"].items())


def deliver(msg):
    global lamport
    lamport = max(lamport, msg["lamport"]) + 1
    for node, counter in msg["vc"].items():
        vc[node] = max(vc.get(node, 0), counter)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    show(msg)


def receive(msg):
    with lock:
        if msg["id"] in received:               # duplicate: ignore
            return
        received.add(msg["id"])
        pending.append(msg)
        progress = True
        while progress:                         # one message may unblock others
            progress = False
            for m in pending[:]:
                if ready(m):
                    pending.remove(m)
                    deliver(m)
                    progress = True


# ---------- key-value store ----------

def leq(x, y):
    """True if clock x is before or equal to clock y."""
    return all(n <= y.get(node, 0) for node, n in x.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(leq(new["vc"], v["vc"]) for v in versions):
        return                                  # old or duplicate
    store[key] = [v for v in versions if not leq(v["vc"], new["vc"])] + [new]


def put(key, value, context):
    with lock:
        writes[key] = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
        clock = dict(context)
        clock[NODE_ID] = writes[key]
        version = {"value": value, "vc": clock}
        add_version(key, version)
        broadcast({"type": "kv", "key": key, "version": version})


def receive_kv(msg):
    with lock:
        add_version(msg["key"], msg["version"])


# ---------- bank and snapshot ----------

# Money and markers use the same queue per peer, so each channel is FIFO:
# a marker can never overtake a transfer that was sent before it.

def send(name, msg):
    """Call with the lock held, so queue order matches the order of events."""
    msg.update({"id": uuid.uuid4().hex, "from": NODE_ID})
    outbox[PEERS[NAMES.index(name)]].put(msg)


def transfer(to, amount):
    global balance
    with lock:
        balance -= amount
        send(to, {"type": "money", "amount": amount})


def record(sid):
    """Save my balance, start recording all channels, send markers. Lock held."""
    snapshots[sid] = {"balance": balance,
                      "in_flight": {name: [] for name in NAMES},
                      "open": set(NAMES)}
    for name in NAMES:
        send(name, {"type": "marker", "snapshot": sid})


def start_snapshot():
    with lock:
        sid = uuid.uuid4().hex
        record(sid)
        return sid


def receive_bank(msg):
    global balance
    with lock:
        if msg["id"] in received:               # duplicate after a retry
            return
        received.add(msg["id"])
        source = msg["from"]
        if msg["type"] == "money":
            balance += msg["amount"]
            for snap in snapshots.values():
                if source in snap["open"]:      # sent before the marker: in flight
                    snap["in_flight"][source].append(msg["amount"])
        else:
            if msg["snapshot"] not in snapshots:
                record(msg["snapshot"])
            snapshots[msg["snapshot"]]["open"].discard(source)


def get_snapshot(sid):
    with lock:
        snap = snapshots.get(sid)
        if snap is None:
            return None
        return {"done": not snap["open"], "balance": snap["balance"],
                "in_flight": {n: list(a) for n, a in snap["in_flight"].items()}}


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = [{"text": m["text"], "from": m["from"],
                             "lamport": m["lamport"], "vc": m["vc"]}
                            for m in log]
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(self.path[len("/kv/"):], []))
            return self.reply(200, {"versions": versions})
        if self.path == "/balance":
            with lock:
                amount = balance
            return self.reply(200, {"balance": amount})
        if self.path.startswith("/snapshot/"):
            snap = get_snapshot(self.path[len("/snapshot/"):])
            if snap is not None:
                return self.reply(200, snap)
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/transfer":
            data = self.body()
            transfer(data["to"], data["amount"])
            return self.reply(200, {"ok": True})
        if self.path == "/snapshot":
            return self.reply(200, {"id": start_snapshot()})
        if self.path == "/internal":
            msg = self.body()
            if msg.get("type") == "kv":
                receive_kv(msg)
            elif msg.get("type") in ("money", "marker"):
                receive_bank(msg)
            else:
                receive(msg)
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            data = self.body()
            put(self.path[len("/kv/"):], data["value"], data.get("context", {}))
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
