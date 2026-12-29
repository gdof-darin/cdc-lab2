"""Distributed logical-clocks lab node.

Implements Parts 1-6 of cdc-lab2 in one HTTP server:
- Lamport clocks and reliable chat broadcast
- Vector clocks
- Causal message delivery
- Replicated multi-version key/value store
- Background retry queues for partition tolerance
- Chandy-Lamport distributed snapshots for money transfers

The supplied compose.yml starts this program three times on port 8000.
"""

from __future__ import annotations

import json
import os
import queue
import threading
import time
import uuid
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlsplit
from urllib.request import Request, urlopen

# Configuration

NODE_ID = os.environ["NODE_ID"]
PEERS = [
    item.strip()
    for item in os.environ.get("PEERS", "").split(",")
    if item.strip()
]
PEER_IDS = [peer.rsplit(":", 1)[0] for peer in PEERS]
PEER_ADDRESS = {peer.rsplit(":", 1)[0]: peer for peer in PEERS}
ALL_NODES = sorted(set([NODE_ID, *PEER_IDS]))
PORT = int(os.environ.get("PORT", "8000"))


# Shared in-memory state

STATE_LOCK = threading.RLock()

# Parts 1-2: clocks and delivered chat messages.
LAMPORT = 0
VECTOR = {node: 0 for node in ALL_NODES}
MESSAGES: list[dict] = []
MESSAGE_COUNTS = {node: 0 for node in ALL_NODES}

# IDs are recorded as soon as an incoming message is accepted, even if it has
# to wait for causal dependencies. This prevents retries from adding it twice.
SEEN_MESSAGE_IDS: set[str] = set()
PENDING_MESSAGES: dict[str, dict] = {}

# Part 4: key -> list of concurrent versions. Internal versions also carry id.
KV_STORE: dict[str, list[dict]] = {}
KV_COUNTERS: dict[str, int] = {}
SEEN_KV_IDS: set[str] = set()

# Part 6: transfers and per-snapshot channel state.
BALANCE = 1000
SEEN_TRANSFER_IDS: set[str] = set()
SNAPSHOTS: dict[str, dict] = {}


# Reliable asynchronous per-peer transport

# There is one FIFO queue and one worker per peer. FIFO ordering is important
# both for causal chat messages and for Chandy-Lamport channel markers.
OUTBOXES = {peer: queue.Queue() for peer in PEERS}


def _post_to_peer(peer: str, path: str, payload: dict) -> bool:
    """Try one HTTP delivery. A timeout keeps a cut peer from blocking a client."""
    data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    request = Request(
        f"http://{peer}{path}",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=0.8) as response:
            response.read()
            return 200 <= response.status < 300
    except Exception:
        # The message remains at the head of this peer's FIFO queue and will
        # be retried. The receiver deduplicates requests that it already got.
        return False


def _peer_worker(peer: str, work_queue: queue.Queue) -> None:
    while True:
        item = work_queue.get()
        try:
            while not _post_to_peer(peer, item["path"], item["payload"]):
                time.sleep(0.15)
        finally:
            work_queue.task_done()


def _enqueue(peer: str, path: str, payload: dict) -> None:
    """Queue an internal message; never performs network I/O in a handler."""
    work_queue = OUTBOXES.get(peer)
    if work_queue is not None:
        work_queue.put({"path": path, "payload": deepcopy(payload)})


def _broadcast(path: str, payload: dict, exclude: str | None = None) -> None:
    for peer in PEERS:
        peer_id = peer.rsplit(":", 1)[0]
        if peer_id != exclude:
            _enqueue(peer, path, payload)


for _peer, _work_queue in OUTBOXES.items():
    threading.Thread(
        target=_peer_worker,
        args=(_peer, _work_queue),
        daemon=True,
        name=f"outbox-{_peer}",
    ).start()


# Clock and chat helpers (Parts 1-3)


def _clock_map(raw: object, field_name: str) -> dict[str, int]:
    """Validate a clock map and return a complete map for this cluster."""
    if not isinstance(raw, dict):
        raise ValueError(f"{field_name} must be a JSON object")

    result = {node: 0 for node in ALL_NODES}
    for node, raw_value in raw.items():
        # Ignore unknown node names, but validate every known counter.
        if node not in result:
            continue
        if isinstance(raw_value, bool):
            raise ValueError(f"invalid {field_name} counter")
        try:
            value = int(raw_value)
        except (TypeError, ValueError):
            raise ValueError(f"invalid {field_name} counter") from None
        if value < 0:
            raise ValueError(f"negative {field_name} counter")
        result[node] = value
    return result


def _message_is_ready(message: dict) -> bool:
    """A message is ready when all messages it had seen are in our log."""
    return all(
        MESSAGE_COUNTS.get(node, 0) >= count
        for node, count in message["seen"].items()
    )


def _deliver_chat_locked(message: dict) -> None:
 
    global LAMPORT

    sender = message["from"]

    # Lamport receive rule.
    LAMPORT = max(LAMPORT, message["lamport"]) + 1

    # Vector receive rule: elementwise maximum, then local increment.
    for node in ALL_NODES:
        VECTOR[node] = max(VECTOR[node], message["vc"].get(node, 0))
    VECTOR[NODE_ID] += 1

    MESSAGES.append(
        {
            "text": message["text"],
            "from": sender,
            "lamport": message["lamport"],
            "vc": dict(message["vc"]),
            "seen": dict(message["seen"]),
        }
    )
    MESSAGE_COUNTS[sender] = MESSAGE_COUNTS.get(sender, 0) + 1


def _drain_pending_locked() -> None:
    """Deliver all currently-ready pending messages, including new dependents."""
    made_progress = True
    while made_progress:
        made_progress = False
        for message_id, message in list(PENDING_MESSAGES.items()):
            if _message_is_ready(message):
                del PENDING_MESSAGES[message_id]
                _deliver_chat_locked(message)
                made_progress = True


def _say(text: str) -> dict:
    """Create a local message; the local log is updated before it is returned."""
    global LAMPORT
    message_id = uuid.uuid4().hex

    with STATE_LOCK:
        LAMPORT += 1
        VECTOR[NODE_ID] += 1

        # seen describes messages already delivered before this send event.
        seen = {
            node: count
            for node, count in MESSAGE_COUNTS.items()
            if count > 0
        }
        payload = {
            "id": message_id,
            "text": text,
            "from": NODE_ID,
            "lamport": LAMPORT,
            "vc": dict(VECTOR),
            "seen": seen,
        }

        MESSAGES.append(
            {
                "text": text,
                "from": NODE_ID,
                "lamport": LAMPORT,
                "vc": dict(VECTOR),
                "seen": seen,
            }
        )
        MESSAGE_COUNTS[NODE_ID] = MESSAGE_COUNTS.get(NODE_ID, 0) + 1
        SEEN_MESSAGE_IDS.add(message_id)

        # Local sends can make previously pending messages deliverable.
        _drain_pending_locked()

        # One queued copy for each peer; sending to all peers is one clock event.
        _broadcast("/_receive", payload)

    return {"ok": True}


def _receive_chat(payload: dict) -> tuple[int, dict]:
    message_id = payload.get("id")
    sender = payload.get("from")
    text = payload.get("text")

    if not isinstance(message_id, str) or not message_id:
        return 400, {"error": "invalid message ID"}
    if not isinstance(sender, str) or sender not in PEER_IDS:
        return 400, {"error": "invalid sender"}
    if not isinstance(text, str):
        return 400, {"error": "text must be a string"}

    raw_lamport = payload.get("lamport")
    if isinstance(raw_lamport, bool):
        return 400, {"error": "invalid Lamport clock"}
    try:
        lamport = int(raw_lamport)
    except (TypeError, ValueError):
        return 400, {"error": "invalid Lamport clock"}
    if lamport < 0:
        return 400, {"error": "negative Lamport clock"}

    try:
        vc = _clock_map(payload.get("vc", {}), "vector clock")
        seen = _clock_map(payload.get("seen", {}), "seen")
    except ValueError as error:
        return 400, {"error": str(error)}

    message = {
        "id": message_id,
        "text": text,
        "from": sender,
        "lamport": lamport,
        "vc": vc,
        "seen": seen,
    }

    with STATE_LOCK:
        if message_id in SEEN_MESSAGE_IDS:
            return 200, {"ok": True, "duplicate": True}

        # Record acceptance before replying so retrying senders cannot enqueue
        # the same message twice, even while its dependencies are missing.
        SEEN_MESSAGE_IDS.add(message_id)
        PENDING_MESSAGES[message_id] = message
        _drain_pending_locked()

    return 200, {"ok": True}

# Replicated multi-version key/value store (Part 4)


def _clock_relation(left: dict, right: dict) -> str:
    """Return before, after, equal, or concurrent for two vector clocks."""
    keys = set(left) | set(right)
    left_le_right = all(left.get(key, 0) <= right.get(key, 0) for key in keys)
    right_le_left = all(right.get(key, 0) <= left.get(key, 0) for key in keys)
    if left_le_right and right_le_left:
        return "equal"
    if left_le_right:
        return "before"
    if right_le_left:
        return "after"
    return "concurrent"


def _public_versions_locked(key: str) -> list[dict]:
    return [
        {"value": version["value"], "vc": dict(version["vc"])}
        for version in KV_STORE.get(key, [])
    ]


def _apply_version_locked(key: str, incoming: dict) -> None:
    """Merge one version into the local multi-value register."""
    value = incoming["value"]
    vc = dict(incoming["vc"])
    version_id = incoming["id"]

    KV_COUNTERS[key] = max(
        KV_COUNTERS.get(key, 0), vc.get(NODE_ID, 0)
    )

    current = KV_STORE.setdefault(key, [])
    relations = [(_clock_relation(old["vc"], vc), old) for old in current]

    # If any existing version is after the incoming one, it already contains
    # all causal information in the incoming version. Ignore the old arrival.
    if any(relation == "after" for relation, _old in relations):
        return

    # Equal clocks represent the same logical version. Avoid exposing it twice.
    if any(
        relation == "equal" and old["value"] == value
        for relation, old in relations
    ):
        return
    if any(relation == "equal" for relation, _old in relations):
        return

    # Drop only versions strictly before the incoming version. Keep all
    # concurrent versions, since vector clocks cannot order those writes.
    kept = [old for relation, old in relations if relation != "before"]
    kept.append({"id": version_id, "value": value, "vc": vc})
    KV_STORE[key] = kept


def _make_local_version_locked(key: str, value: object, context: dict) -> dict:
    context_clock = _clock_map(context, "context")
    next_counter = max(
        KV_COUNTERS.get(key, 0),
        context_clock.get(NODE_ID, 0),
    ) + 1
    context_clock[NODE_ID] = next_counter
    KV_COUNTERS[key] = next_counter
    return {
        "id": uuid.uuid4().hex,
        "value": value,
        "vc": context_clock,
    }


def _receive_kv(payload: dict) -> tuple[int, dict]:
    sender = payload.get("from")
    key = payload.get("key")
    version = payload.get("version")

    if sender not in PEER_IDS or not isinstance(key, str) or not key:
        return 400, {"error": "invalid replicated write"}
    if not isinstance(version, dict) or not isinstance(version.get("id"), str):
        return 400, {"error": "invalid version"}
    if "value" not in version:
        return 400, {"error": "missing value"}

    try:
        vc = _clock_map(version.get("vc"), "version vector clock")
    except ValueError as error:
        return 400, {"error": str(error)}

    incoming = {
        "id": version["id"],
        "value": version["value"],
        "vc": vc,
    }

    with STATE_LOCK:
        if incoming["id"] in SEEN_KV_IDS:
            return 200, {"ok": True, "duplicate": True}

        SEEN_KV_IDS.add(incoming["id"])
        _apply_version_locked(key, incoming)

        # Gossip the version to the remaining nodes. The ID suppresses loops.
        outgoing = {"from": NODE_ID, "key": key, "version": incoming}
        _broadcast("/_kv/receive", outgoing, exclude=sender)

    return 200, {"ok": True}


# Bank transfers and Chandy-Lamport snapshots (Part 6)


def _new_snapshot_locked(snapshot_id: str) -> dict:
    """Record local state and start recording every incoming channel."""
    state = {
        "balance": BALANCE,
        "in_flight": {peer_id: [] for peer_id in PEER_IDS},
        "recording": set(PEER_IDS),
        "markers_received": set(),
        "done": not PEER_IDS,
    }
    SNAPSHOTS[snapshot_id] = state

    # Enqueue markers while holding STATE_LOCK. A concurrent transfer to a
    # peer is therefore queued either before or after this marker, never in an
    # ambiguous order. The peer queue preserves that FIFO order on the wire.
    marker = {"id": snapshot_id, "from": NODE_ID}
    _broadcast("/_snapshot/marker", marker)
    return state


def _receive_marker(payload: dict) -> tuple[int, dict]:
    snapshot_id = payload.get("id")
    sender = payload.get("from")
    if not isinstance(snapshot_id, str) or not snapshot_id or sender not in PEER_IDS:
        return 400, {"error": "invalid snapshot marker"}

    with STATE_LOCK:
        state = SNAPSHOTS.get(snapshot_id)
        if state is None:
            # First marker: record local state and forward markers once.
            state = _new_snapshot_locked(snapshot_id)

        # The marker closes this sender's incoming channel for this snapshot.
        state["markers_received"].add(sender)
        state["recording"].discard(sender)
        state["done"] = set(PEER_IDS).issubset(state["markers_received"])

    return 200, {"ok": True}


def _receive_transfer(payload: dict) -> tuple[int, dict]:
    global BALANCE

    transfer_id = payload.get("id")
    sender = payload.get("from")
    amount = payload.get("amount")

    if not isinstance(transfer_id, str) or not transfer_id or sender not in PEER_IDS:
        return 400, {"error": "invalid transfer"}
    if isinstance(amount, bool):
        return 400, {"error": "invalid amount"}
    try:
        amount = int(amount)
    except (TypeError, ValueError):
        return 400, {"error": "invalid amount"}
    if amount <= 0:
        return 400, {"error": "amount must be positive"}

    with STATE_LOCK:
        if transfer_id in SEEN_TRANSFER_IDS:
            return 200, {"ok": True, "duplicate": True}

        SEEN_TRANSFER_IDS.add(transfer_id)

        # If this incoming channel is still being recorded, the transfer was
        # sent after our local snapshot and before its marker on that channel.
        for state in SNAPSHOTS.values():
            if sender in state["recording"]:
                state["in_flight"][sender].append(amount)

        BALANCE += amount

    return 200, {"ok": True}


# HTTP API

class Handler(BaseHTTPRequestHandler):
    server_version = "LogicalClockLab/1.0"

    def _reply(self, status: int, body: dict) -> None:
        data = json.dumps(body, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _body(self) -> dict | None:
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b"{}"
            value = json.loads(raw or b"{}")
            return value if isinstance(value, dict) else None
        except (ValueError, json.JSONDecodeError, OSError):
            return None

    def _path(self) -> str:
        return urlsplit(self.path).path

    def do_GET(self) -> None:
        path = self._path()

        if path == "/health":
            return self._reply(200, {"node": NODE_ID})

        if path == "/log":
            with STATE_LOCK:
                messages = deepcopy(MESSAGES)
            return self._reply(200, {"messages": messages})

        if path.startswith("/kv/"):
            key = unquote(path[len("/kv/"):])
            if not key:
                return self._reply(404, {"error": "missing key"})
            with STATE_LOCK:
                versions = _public_versions_locked(key)
            return self._reply(200, {"versions": versions})

        if path == "/balance":
            with STATE_LOCK:
                balance = BALANCE
            return self._reply(200, {"balance": balance})

        if path.startswith("/snapshot/"):
            snapshot_id = unquote(path[len("/snapshot/"):])
            with STATE_LOCK:
                state = SNAPSHOTS.get(snapshot_id)
                if state is None:
                    return self._reply(404, {"error": "unknown snapshot"})
                answer = {
                    "done": bool(state["done"]),
                    "balance": state["balance"],
                    "in_flight": deepcopy(state["in_flight"]),
                }
            return self._reply(200, answer)

        return self._reply(404, {"error": "not found"})

    def do_POST(self) -> None:
        path = self._path()
        payload = self._body()
        if payload is None:
            return self._reply(400, {"error": "body must be a JSON object"})

        if path == "/say":
            text = payload.get("text")
            if not isinstance(text, str):
                return self._reply(400, {"error": "text must be a string"})
            return self._reply(200, _say(text))

        if path == "/_receive":
            status, answer = _receive_chat(payload)
            return self._reply(status, answer)

        if path == "/_kv/receive":
            status, answer = _receive_kv(payload)
            return self._reply(status, answer)

        if path == "/transfer":
            global BALANCE
            target = payload.get("to")
            amount = payload.get("amount")
            if target not in PEER_ADDRESS:
                return self._reply(400, {"error": "unknown transfer target"})
            if isinstance(amount, bool):
                return self._reply(400, {"error": "invalid amount"})
            try:
                amount = int(amount)
            except (TypeError, ValueError):
                return self._reply(400, {"error": "invalid amount"})
            if amount <= 0:
                return self._reply(400, {"error": "amount must be positive"})

            transfer_id = uuid.uuid4().hex
            with STATE_LOCK:
                if amount > BALANCE:
                    return self._reply(400, {"error": "insufficient balance"})
                BALANCE -= amount
                outgoing = {
                    "id": transfer_id,
                    "from": NODE_ID,
                    "amount": amount,
                }
                _enqueue(PEER_ADDRESS[target], "/_transfer/receive", outgoing)
            return self._reply(200, {"ok": True})

        if path == "/_transfer/receive":
            status, answer = _receive_transfer(payload)
            return self._reply(status, answer)

        if path == "/snapshot":
            snapshot_id = uuid.uuid4().hex
            with STATE_LOCK:
                _new_snapshot_locked(snapshot_id)
            return self._reply(200, {"id": snapshot_id})

        if path == "/_snapshot/marker":
            status, answer = _receive_marker(payload)
            return self._reply(status, answer)

        return self._reply(404, {"error": "not found"})

    def do_PUT(self) -> None:
        path = self._path()
        if not path.startswith("/kv/"):
            return self._reply(404, {"error": "not found"})

        key = unquote(path[len("/kv/"):])
        if not key:
            return self._reply(404, {"error": "missing key"})

        payload = self._body()
        if payload is None or "value" not in payload:
            return self._reply(400, {"error": "body must contain value"})

        context = payload.get("context", {})
        if context is None:
            context = {}
        if not isinstance(context, dict):
            return self._reply(400, {"error": "context must be a JSON object"})

        try:
            with STATE_LOCK:
                version = _make_local_version_locked(key, payload["value"], context)
                SEEN_KV_IDS.add(version["id"])
                _apply_version_locked(key, version)

                # Replication is queued and never waits for a peer or partition.
                outgoing = {
                    "from": NODE_ID,
                    "key": key,
                    "version": version,
                }
                _broadcast("/_kv/receive", outgoing)
        except ValueError as error:
            return self._reply(400, {"error": str(error)})

        return self._reply(200, {"ok": True})

    def log_message(self, *_args) -> None:
        # Keep container output readable; tests inspect HTTP responses instead.
        pass

# Start the node


ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
