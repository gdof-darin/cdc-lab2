"""One node: chat with Lamport clocks and retrying peer delivery."""

import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen

NODE_ID = os.environ["NODE_ID"]
PEERS = [peer.strip() for peer in os.environ["PEERS"].split(",") if peer.strip()]

STATE_LOCK = threading.RLock()
LAMPORT = 0
MESSAGES = []
SEEN_MESSAGE_IDS = set()
PEER_QUEUES = {peer: queue.Queue() for peer in PEERS}


def post_to_peer(peer, message):
    data = json.dumps(message).encode("utf-8")

    request = Request(
        f"http://{peer}/_receive",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with urlopen(request, timeout=0.5) as response:
            response.read()
            return 200 <= response.status < 300
    except Exception:
        return False


def replicate_forever(peer, message_queue):
    while True:
        message = message_queue.get()

        while not post_to_peer(peer, message):
            time.sleep(0.25)

        message_queue.task_done()


# Each peer has its own worker so that an unavailable node
# does not prevent delivery to the other node.
for peer, message_queue in PEER_QUEUES.items():
    threading.Thread(
        target=replicate_forever,
        args=(peer, message_queue),
        daemon=True,
        name=f"replicate-{peer}",
    ).start()


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode("utf-8")

        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b"{}"
            value = json.loads(raw or b"{}")

            return value if isinstance(value, dict) else None
        except (ValueError, json.JSONDecodeError):
            return None

    def do_GET(self):

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with STATE_LOCK:
                result = [dict(message) for message in MESSAGES]

            return self.reply(200, {"messages": result})

        return self.reply(404, {"error": "not found"})

    def do_POST(self):

        incoming = self.body()

        if incoming is None:
            return self.reply(400, {
                "error": "body must be a JSON object"
            })

        # A client sends a new message to this node.
        if self.path == "/say":

            if "text" not in incoming:
                return self.reply(400, {"error": "missing text"})

            message_id = uuid.uuid4().hex

            with STATE_LOCK:
                global LAMPORT

                # Sending is one logical event.
                LAMPORT += 1

                record = {
                    "text": incoming["text"],
                    "from": NODE_ID,
                    "lamport": LAMPORT,
                }

                MESSAGES.append(record)
                SEEN_MESSAGE_IDS.add(message_id)

                payload = {**record, "id": message_id}

                # Queue delivery without waiting for other nodes.
                for message_queue in PEER_QUEUES.values():
                    message_queue.put(dict(payload))

            return self.reply(200, {"ok": True})

        # Another node delivers a message to this node.
        if self.path == "/_receive":

            message_id = incoming.get("id")
            sender = incoming.get("from")
            text = incoming.get("text")

            try:
                received_lamport = int(incoming["lamport"])
            except (KeyError, TypeError, ValueError):
                return self.reply(400, {"error": "invalid message"})

            if not message_id or not sender:
                return self.reply(400, {"error": "invalid message"})

            with STATE_LOCK:

                # Ignore duplicate messages.
                if message_id in SEEN_MESSAGE_IDS:
                    return self.reply(200, {
                        "ok": True,
                        "duplicate": True
                    })

                # Receiving is another logical event.
                LAMPORT = max(LAMPORT, received_lamport) + 1

                MESSAGES.append({
                    "text": text,
                    "from": sender,
                    "lamport": received_lamport,
                })

                SEEN_MESSAGE_IDS.add(message_id)

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000),
    Handler
).serve_forever()
