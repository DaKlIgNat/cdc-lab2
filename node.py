"""One in-memory replica. Only the per-peer workers wait for the network."""
import json
import os
import time
from collections import Counter, defaultdict, deque
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import count
from queue import SimpleQueue
from threading import Lock, Thread
from urllib.parse import unquote, urlsplit
from uuid import uuid4


def covers(have, need):
    return all(have.get(node, 0) >= n for node, n in need.items())


class Store:
    """Only writes to a key advance that key's clock."""

    def __init__(self, name):
        self.name = name
        self.last_write = Counter()
        self.versions = {}

    def write(self, key, value, context):
        if not isinstance(context, dict) or any(
            type(n) is not int or n < 0 for n in context.values()
        ):
            raise ValueError("invalid context")
        # Only the client can say which concurrent versions this write replaces.
        vc = context.copy()
        vc[self.name] = max(self.last_write[key], vc.get(self.name, 0)) + 1
        version = {"value": value, "vc": vc}
        self.merge(key, version)
        return version

    def merge(self, key, incoming):
        vc = incoming["vc"]
        self.last_write[key] = max(self.last_write[key], vc.get(self.name, 0))
        current = self.versions.get(key, [])
        if any(covers(v["vc"], vc) for v in current):
            return  # An equal or newer version already exists.
        concurrent = [v for v in current if not covers(vc, v["vc"])]
        self.versions[key] = concurrent + [incoming]


def deliver(address, sender, outbox):
    """One outstanding request per directed link, with the same number on retries."""
    for seq in count(1):
        packet = {"sender": sender, "seq": seq, **outbox.get()}
        data = json.dumps(packet).encode()
        while True:
            conn = HTTPConnection(address, timeout=0.8)
            try:
                conn.request("POST", "/peer", data, {"Content-Type": "application/json"})
                response = conn.getresponse()
                response.read()
                if response.status == 200:
                    break
            except (OSError, HTTPException):
                pass  # The peer may already have applied it and lost the reply.
            finally:
                conn.close()
            time.sleep(0.1)


class Snapshot:
    def __init__(self, balance, peers):
        self.balance = balance
        self.open_channels = set(peers)
        self.in_flight = {peer: [] for peer in peers}

    def result(self):
        return {
            "done": not self.open_channels,
            "balance": self.balance,
            "in_flight": {p: amounts.copy() for p, amounts in self.in_flight.items()},
        }


class Node:
    def __init__(self, name, addresses):
        self.name = name
        self.lock = Lock()
        self.outboxes = {}
        self.received = Counter()
        self.lamport = 0
        self.clock = Counter()
        self.log = []
        self.seen = Counter()
        self.pending = defaultdict(deque)
        self.store = Store(name)
        self.balance = 1000
        self.snapshots = {}
        for address in addresses:
            peer = address.split(":")[0]
            queue = self.outboxes[peer] = SimpleQueue()
            Thread(target=deliver, args=(address, name, queue), daemon=True).start()

    def broadcast(self, packet):
        for queue in self.outboxes.values():
            queue.put(packet)

    def say(self, text):
        self.lamport += 1
        self.clock[self.name] += 1
        message = {"from": self.name, "text": text, "lamport": self.lamport,
                   "vc": dict(self.clock)}
        # Dependencies count log entries before this send, not all clock events.
        self.broadcast({"kind": "chat", "message": message, "seen": dict(self.seen)})
        self.log.append(message)
        self.seen[self.name] += 1
        self.release_ready()

    def release_ready(self):
        # Each sender is FIFO. A delivery can unblock the head of another queue.
        while True:
            for queue in self.pending.values():
                if queue and covers(self.seen, queue[0]["seen"]):
                    message = queue.popleft()["message"]
                    self.lamport = max(self.lamport, message["lamport"]) + 1
                    for node, value in message["vc"].items():
                        self.clock[node] = max(self.clock[node], value)
                    self.clock[self.name] += 1
                    self.log.append(message)
                    self.seen[message["from"]] += 1
                    break
            else:
                return

    def mark(self, sid, sender=None):
        if sid not in self.snapshots:
            # The node lock keeps the balance capture and marker enqueue atomic.
            # Each marker follows all earlier transfers on the same FIFO link.
            self.snapshots[sid] = Snapshot(self.balance, self.outboxes)
            self.broadcast({"kind": "marker", "id": sid})
        if sender is not None:
            self.snapshots[sid].open_channels.discard(sender)

    def credit(self, sender, amount):
        self.balance += amount
        for record in self.snapshots.values():
            if sender in record.open_channels:
                record.in_flight[sender].append(amount)

    def receive(self, packet):
        sender, seq = packet["sender"], packet["seq"]
        if sender not in self.outboxes or type(seq) is not int or seq <= 0:
            return 400, {"error": "invalid channel"}
        if seq <= self.received[sender]:
            return 200, {}
        if seq != self.received[sender] + 1:
            return 409, {"error": "out of order"}

        if packet["kind"] == "chat":
            self.pending[sender].append(packet)
            self.release_ready()
        elif packet["kind"] == "write":
            self.store.merge(packet["key"], packet["version"])
        elif packet["kind"] == "transfer":
            self.credit(sender, packet["amount"])
        elif packet["kind"] == "marker":
            self.mark(packet["id"], sender)
        else:
            return 400, {"error": "unknown message type"}
        self.received[sender] = seq
        return 200, {}

    def handle(self, method, path, body):
        if path.startswith("/kv/") and len(path) > 4:
            key = path[4:]
            if method == "GET":
                return 200, {"versions": self.store.versions.get(key, [])}
            if method == "PUT":
                version = self.store.write(key, body["value"], body.get("context", {}))
                self.broadcast({"kind": "write", "key": key, "version": version})
                return 200, version
        if method == "GET":
            if path == "/health":
                return 200, {"node": self.name}
            if path == "/log":
                return 200, {"messages": self.log.copy()}
            if path == "/balance":
                return 200, {"balance": self.balance}
            if path.startswith("/snapshot/"):
                record = self.snapshots.get(path.removeprefix("/snapshot/"))
                if record is None:
                    return 404, {"error": "unknown snapshot"}
                return 200, record.result()
        if method == "POST":
            if path == "/peer":
                return self.receive(body)
            if path == "/say" and isinstance(body.get("text"), str):
                self.say(body["text"])
                return 200, {}
            if path == "/transfer":
                target, amount = body["to"], body["amount"]
                if target not in self.outboxes or type(amount) is not int or amount <= 0:
                    return 400, {"error": "invalid transfer"}
                self.balance -= amount
                self.outboxes[target].put({"kind": "transfer", "amount": amount})
                return 200, {}
            if path == "/snapshot":
                sid = uuid4().hex
                self.mark(sid)
                return 200, {"id": sid}
        return 404, {"error": "unknown request"}


class Handler(BaseHTTPRequestHandler):
    def request_json(self):
        node = self.server.node
        try:
            size = int(self.headers.get("Content-Length", 0))
            if size < 0:
                raise ValueError
            body = json.loads(self.rfile.read(size) or b"{}")
            if not isinstance(body, dict):
                raise ValueError
            path = unquote(urlsplit(self.path).path)
            with node.lock:
                status, result = node.handle(self.command, path, body)
        except (KeyError, ValueError, TypeError):
            status, result = 400, {"error": "invalid request"}
        data = json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = request_json

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    server.node = Node(os.environ["NODE_ID"], os.environ["PEERS"].split(","))
    server.serve_forever()
