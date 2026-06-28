# orchestration.py

from dataclasses import asdict, dataclass
import asyncio
import time
import json
import random
import uuid
from pathlib import Path
import os
import tempfile


@dataclass
class Peer:
    node_id: str
    host: str
    port: int
    last_seen: float


@dataclass(slots=True)
class Node:
    node_id: str
    host: str
    port: int
    last_seen: float


class ClusterRegistry:
    def __init__(self):
        self.peers: dict[str, Peer] = {}

    def update_peer(self, peer: Peer):
        self.peers[peer.node_id] = peer

    def remove_dead(self, timeout=10):
        now = time.time()

        dead = [k for k, v in self.peers.items() if now - v.last_seen > timeout]

        for k in dead:
            del self.peers[k]


class OrchestratorClient:
    def __init__(
        self, node_id, host, port, cluster_registry=None, service_registry=None
    ):
        self.node_id = node_id
        self.host = host
        self.port = port
        # cluster membership registry (peers)
        self.cluster_registry = cluster_registry
        # service registry to update remote workers metadata
        self.service_registry = service_registry
        self._pending_worker_updates: list[tuple[str, dict]] = []
        # connection state and persistent pending worker updates (JSONL)
        self.connected = False
        base = Path.cwd()
        # Use node-specific filename when node_id provided (helps tests and inspection).
        # Fall back to a unique per-process filename when node_id is not available.
        if self.node_id:
            fname = f".registry_updates_{self.node_id}.jsonl"
        else:
            unique = f"{os.getpid()}_{uuid.uuid4().hex[:8]}"
            fname = f".registry_updates_{unique}.jsonl"
        self._persist_path = str(base.joinpath(fname))
        try:
            Path(self._persist_path).parent.mkdir(parents=True, exist_ok=True)
            Path(self._persist_path).touch(exist_ok=True)
        except Exception:
            # best-effort; if persistence fails we'll still queue in memory
            self._persist_path = None

        # lock to serialize access to the persistence file
        self._persist_lock = asyncio.Lock()

    async def connect(self, host: str = "127.0.0.1", port: int = 9100):
        # idempotent connect; useful for tests to override orchestrator address
        if getattr(self, "connected", False) and getattr(self, "writer", None):
            return

        self.reader, self.writer = await asyncio.open_connection(host, port)
        self.connected = True
        # flush any pending worker updates
        await self._flush_pending_updates()

    async def register(self, msg: dict):
        # update our client identity from startup message so subsequent
        # register_worker calls include correct node_id/host/port
        try:
            self.node_id = msg.get("node_id")
            self.host = msg.get("host")
            self.port = msg.get("port")
        except Exception:
            pass

        # rotate persistence file to a node-specific name for easier inspection
        try:
            if self._persist_path and self.node_id:
                async with self._persist_lock:
                    cur = Path(self._persist_path)
                    newname = Path.cwd().joinpath(
                        f".registry_updates_{self.node_id}.jsonl"
                    )
                    if cur.exists() and cur.resolve() != newname.resolve():
                        try:
                            # if target exists, append contents then remove temp
                            if newname.exists():
                                with (
                                    open(newname, "a", encoding="utf-8") as nf,
                                    open(cur, "r", encoding="utf-8") as cf,
                                ):
                                    nf.write(cf.read())
                                cur.unlink()
                            else:
                                os.replace(str(cur), str(newname))
                            self._persist_path = str(newname)
                        except Exception:
                            pass
        except Exception:
            pass

        await self.send(
            {
                "type": "register",
                "node_id": msg["node_id"],
                "host": msg["host"],
                "port": msg["port"],
            }
        )

    async def register_worker(self, info: dict):
        # info expected: {"topic": str, "worker_id": Optional[str]}
        payload = {
            "type": "registry_add",
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "topic": info.get("topic"),
            "worker_id": info.get("worker_id"),
        }
        # persist update to local JSONL to guarantee delivery
        entry = {
            "id": uuid.uuid4().hex,
            "action": "add",
            "payload": payload,
            "created_at": time.time(),
        }
        try:
            if self._persist_path:
                async with self._persist_lock:
                    with open(self._persist_path, "a", encoding="utf-8") as f:
                        f.write(json.dumps(entry) + "\n")
        except Exception:
            # fallback to in-memory queue if persistence fails
            self._pending_worker_updates.append(("add", payload))
            if not getattr(self, "writer", None) or not self.connected:
                return

        # attempt to flush immediately when connected
        if getattr(self, "writer", None) and self.connected:
            await self._flush_pending_updates()

    async def unregister_worker(self, info: dict):
        payload = {
            "type": "registry_remove",
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "worker_id": info.get("worker_id"),
        }
        if info.get("topic"):
            payload["topic"] = info.get("topic")
        entry = {
            "id": uuid.uuid4().hex,
            "action": "remove",
            "payload": payload,
            "created_at": time.time(),
        }
        try:
            if self._persist_path:
                async with self._persist_lock:
                    with open(self._persist_path, "a", encoding="utf-8") as f:
                        f.write(json.dumps(entry) + "\n")
        except Exception:
            self._pending_worker_updates.append(("remove", payload))
            if not getattr(self, "writer", None) or not self.connected:
                return

        if getattr(self, "writer", None) and self.connected:
            await self._flush_pending_updates()

    async def _flush_pending_updates(self):
        # read pending entries from JSONL and attempt to deliver them with ACK
        entries = []
        if self._persist_path:
            try:
                async with self._persist_lock:
                    with open(self._persist_path, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if not line:
                                continue
                            try:
                                obj = json.loads(line)
                                entries.append(obj)
                            except Exception:
                                # skip bad lines
                                continue
            except Exception:
                entries = []

        # also include in-memory queued updates
        if self._pending_worker_updates:
            for act, payload in self._pending_worker_updates:
                entries.append(
                    {
                        "id": uuid.uuid4().hex,
                        "action": act,
                        "payload": payload,
                        "created_at": time.time(),
                    }
                )
            self._pending_worker_updates.clear()

        if not entries:
            return

        remaining = []

        for entry in entries:
            payload = entry.get("payload")
            # ensure writer available
            if not getattr(self, "writer", None):
                remaining.append(entry)
                continue

            try:
                # include update_id so orchestrator can echo it back for deterministic ack
                send_payload = dict(payload)
                if entry.get("id"):
                    send_payload["update_id"] = entry.get("id")

                self.writer.write((json.dumps(send_payload) + "\n").encode())
                await self.writer.drain()

                try:
                    line = await asyncio.wait_for(self.reader.readline(), timeout=2.0)
                    if not line:
                        # connection closed; keep remaining including this
                        remaining.append(entry)
                        break
                    try:
                        resp = json.loads(line.decode())
                        if resp.get("status") == "ok":
                            # if update_id present, ensure it matches our entry id
                            if (
                                entry.get("id")
                                and resp.get("update_id")
                                and resp.get("update_id") == entry.get("id")
                            ):
                                continue
                            # if no update_id negotiation, accept generic ok
                            if not entry.get("id"):
                                continue
                            remaining.append(entry)
                        else:
                            remaining.append(entry)
                    except Exception:
                        remaining.append(entry)
                except asyncio.TimeoutError:
                    remaining.append(entry)
            except Exception:
                remaining.append(entry)

        # rewrite persistence file with remaining entries atomically
        if self._persist_path is not None:
            try:
                async with self._persist_lock:
                    dirn = os.path.dirname(self._persist_path) or "."
                    with tempfile.NamedTemporaryFile(
                        "w", encoding="utf-8", dir=dirn, delete=False
                    ) as tf:
                        for e in remaining:
                            tf.write(json.dumps(e) + "\n")
                        tmpname = tf.name
                    os.replace(tmpname, self._persist_path)
            except Exception:
                # if rewrite fails, keep remaining in memory
                self._pending_worker_updates.extend(
                    [(e.get("action"), e.get("payload")) for e in remaining]
                )

    async def heartbeat_loop(self):

        while True:
            await self.send({"type": "heartbeat", "node_id": self.node_id})

            await asyncio.sleep(2)

    async def sync_loop(self):

        while True:
            # request cluster membership state
            try:
                await self.send({"type": "cluster_state"})
                line = await self.reader.readline()
                state = json.loads(line)
                if self.cluster_registry is not None:
                    for item in state:
                        self.cluster_registry.update_peer(Peer(**item))
            except Exception:
                pass

            # request registry state (workers across cluster)
            try:
                await self.send({"type": "registry_state"})
                line = await self.reader.readline()
                state = json.loads(line)
                # state expected to be list of {topic,node_id,host,port,worker_id}
                if self.service_registry is not None:
                    # clear and repopulate remote workers - simple approach
                    # Note: keep local remote_workers entries additive to avoid removing local workers
                    for item in state:
                        try:
                            from .registry import RemoteWorker

                            rw = RemoteWorker(
                                node_id=item.get("node_id"),
                                host=item.get("host"),
                                port=item.get("port"),
                                worker_id=item.get("worker_id"),
                            )

                            self.service_registry.register_remote(item.get("topic"), rw)
                        except Exception:
                            pass
            except Exception:
                pass

            await asyncio.sleep(5)

    async def send(self, payload: dict):
        # ensure writer is available
        if not getattr(self, "writer", None):
            raise RuntimeError("OrchestratorClient not connected")

        try:
            self.writer.write((json.dumps(payload) + "\n").encode())
            await self.writer.drain()
        except Exception:
            # mark disconnected to cause buffering of further updates
            self.connected = False
            raise


class GossipManager:
    def __init__(self, registry):
        self.registry = registry

    async def gossip_loop(self):

        while True:
            peers = list(self.registry.peers.values())

            if not peers:
                await asyncio.sleep(1)
                continue

            peer = random.choice(peers)

            try:
                r, w = await asyncio.open_connection(peer.host, peer.port)
                payload = {"type": "gossip", "nodes": list(self.registry.peers.keys())}
                w.write((json.dumps(payload) + "\n").encode())
                await w.drain()
                w.close()

            except Exception:
                pass

            await asyncio.sleep(1)


class Orchestrator:
    def __init__(self):
        self.nodes: dict[str, Node] = {}
        self.lock = asyncio.Lock()
        # workers across nodes: topic -> [ {node_id, host, port, worker_id, last_seen} ]
        self.workers: dict[str, list[dict]] = {}
        self.worker_timeout = 30.0

    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection("127.0.0.1", 9100)

    async def register(self, msg: dict):
        async with self.lock:
            node = Node(
                node_id=msg["node_id"],
                host=msg["host"],
                port=msg["port"],
                last_seen=time.time(),
            )

            self.nodes[node.node_id] = node

            print(f"[REGISTER] {node.node_id} {node.host}:{node.port}")

    async def register_worker(self, msg: dict):
        # msg: {node_id, host, port, topic, worker_id}
        topic = msg.get("topic")
        if not topic:
            return
        async with self.lock:
            lst = self.workers.setdefault(topic, [])
            now = time.time()
            entry = {
                "node_id": msg.get("node_id"),
                "host": msg.get("host"),
                "port": msg.get("port"),
                "worker_id": msg.get("worker_id"),
                "last_seen": now,
            }
            # avoid duplicates and refresh last_seen for existing worker entry
            found = False
            for e in lst:
                same_worker_id = bool(entry.get("worker_id")) and e.get(
                    "worker_id"
                ) == entry.get("worker_id")
                same_endpoint = (
                    e.get("node_id") == entry.get("node_id")
                    and e.get("host") == entry.get("host")
                    and e.get("port") == entry.get("port")
                )
                if same_worker_id or same_endpoint:
                    e["node_id"] = entry["node_id"]
                    e["host"] = entry["host"]
                    e["port"] = entry["port"]
                    e["worker_id"] = entry["worker_id"]
                    e["last_seen"] = now
                    found = True
                    break
            if not found:
                lst.append(entry)
                print(
                    f"[REGISTER_WORKER] topic={topic} worker_id={entry.get('worker_id')} node={entry.get('node_id')} host={entry.get('host')}:{entry.get('port')}"
                )

    async def unregister_worker(self, msg: dict):
        # msg: {node_id, host, port, worker_id}
        async with self.lock:
            topic = msg.get("topic")
            if topic:
                lst = self.workers.get(topic, [])
                newlst = [
                    e
                    for e in lst
                    if not (
                        (
                            msg.get("worker_id")
                            and e.get("worker_id") == msg.get("worker_id")
                        )
                        or (
                            e.get("host") == msg.get("host")
                            and e.get("port") == msg.get("port")
                        )
                    )
                ]
                if newlst:
                    self.workers[topic] = newlst
                else:
                    self.workers.pop(topic, None)
                return

            for topic, lst in list(self.workers.items()):
                newlst = [
                    e
                    for e in lst
                    if not (
                        (
                            msg.get("worker_id")
                            and e.get("worker_id") == msg.get("worker_id")
                        )
                        or (
                            e.get("host") == msg.get("host")
                            and e.get("port") == msg.get("port")
                        )
                    )
                ]
                if newlst:
                    self.workers[topic] = newlst
                else:
                    del self.workers[topic]

    async def registry_state(self):
        async with self.lock:
            out = []
            for topic, lst in self.workers.items():
                for e in lst:
                    rec = {
                        "topic": topic,
                        "node_id": e.get("node_id"),
                        "host": e.get("host"),
                        "port": e.get("port"),
                        "worker_id": e.get("worker_id"),
                    }
                    out.append(rec)
            return out

    async def heartbeat(self, msg: dict):

        node_id = msg["node_id"]

        async with self.lock:
            node = self.nodes.get(node_id)

            if node:
                node.last_seen = time.time()

    async def unregister(self, msg: dict):

        node_id = msg["node_id"]

        async with self.lock:
            if node_id in self.nodes:
                del self.nodes[node_id]

                print(f"[UNREGISTER] {node_id}")

    async def cluster_state(self):

        async with self.lock:
            return [asdict(node) for node in self.nodes.values()]

    async def cleanup_loop(self):

        while True:
            now = time.time()

            async with self.lock:
                dead_nodes = [
                    node_id
                    for node_id, node in self.nodes.items()
                    if now - node.last_seen > 10
                ]

                for node_id in dead_nodes:
                    del self.nodes[node_id]

                    print(f"[TIMEOUT] {node_id}")

                # purge workers from dead nodes and stale workers by last_seen
                for topic, lst in list(self.workers.items()):
                    filtered = []
                    for w in lst:
                        node_id = w.get("node_id")
                        w_last_seen = w.get("last_seen", 0)
                        node = self.nodes.get(node_id)

                        if node is None:
                            continue

                        # Keep worker while node is healthy and effective freshness is within TTL.
                        # Node heartbeat refreshes broker liveness; worker registrations refresh worker liveness.
                        effective_last_seen = max(w_last_seen, node.last_seen)
                        if now - effective_last_seen <= self.worker_timeout:
                            filtered.append(w)

                    if filtered:
                        self.workers[topic] = filtered
                    else:
                        del self.workers[topic]

            await asyncio.sleep(2)

    async def handle(self, reader, writer):

        peer = writer.get_extra_info("peername")

        try:
            while True:
                line = await reader.readline()

                if not line:
                    break

                msg = json.loads(line.decode())

                msg_type = msg["type"]

                if msg_type == "register":
                    await self.register(msg)

                    resp = {"status": "ok"}
                    if msg.get("update_id"):
                        resp["update_id"] = msg.get("update_id")

                    writer.write((json.dumps(resp) + "\n").encode())

                elif msg_type == "heartbeat":
                    await self.heartbeat(msg)

                    writer.write(b'{"status":"ok"}\n')

                elif msg_type == "unregister":
                    await self.unregister(msg)

                    resp = {"status": "ok"}
                    if msg.get("update_id"):
                        resp["update_id"] = msg.get("update_id")

                    writer.write((json.dumps(resp) + "\n").encode())

                elif msg_type == "registry_add":
                    await self.register_worker(msg)

                    resp = {"status": "ok"}
                    if msg.get("update_id"):
                        resp["update_id"] = msg.get("update_id")

                    writer.write((json.dumps(resp) + "\n").encode())

                elif msg_type == "registry_remove":
                    await self.unregister_worker(msg)

                    resp = {"status": "ok"}
                    if msg.get("update_id"):
                        resp["update_id"] = msg.get("update_id")

                    writer.write((json.dumps(resp) + "\n").encode())

                elif msg_type == "cluster_state":
                    state = await self.cluster_state()

                    writer.write((json.dumps(state) + "\n").encode())

                elif msg_type == "registry_state":
                    state = await self.registry_state()

                    writer.write((json.dumps(state) + "\n").encode())

                else:
                    writer.write(b'{"error":"unknown_command"}\n')

                await writer.drain()

        except Exception as exc:
            print(f"[ERROR] {peer}: {exc}")

        finally:
            writer.close()

            await writer.wait_closed()
