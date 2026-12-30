"""One node of the replicated chat."""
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
outbox = {peer: queue.Queue() for peer in PEERS}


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
        for q in outbox.values():
            q.put(msg)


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
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def do_POST(self):
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/internal":
            receive(self.body())
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
