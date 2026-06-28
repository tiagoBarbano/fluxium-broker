from collections import defaultdict
from dataclasses import dataclass
from typing import Callable
try:
    from .monitoring import set_workers_count
except Exception:
    set_workers_count = lambda n: None


@dataclass
class RemoteWorker:
    node_id: str
    host: str
    port: int
    worker_id: str | None = None
    remote: bool = True


class ServiceRegistry:

    def __init__(self, on_update: Callable[[str, dict], None] | None = None):
        # local connections: topic -> [Connection]
        self.workers = defaultdict(list)
        # round-robin counters per topic
        self.counter = {}
        # last seen timestamps for local connections
        self.last_seen = {}
        # remote workers metadata: topic -> [RemoteWorker]
        self.remote_workers: dict[str, list[RemoteWorker]] = {}
        # optional callback triggered on local register/unregister to replicate
        self.on_update = on_update

    def register(self, topic, connection):
        self.workers[topic].append(connection)
        # mark connection as seen now
        self.last_seen[connection] = __import__("time").time()
        try:
            # update worker count metric
            total = sum(len(v) for v in self.workers.values())
            set_workers_count(total)
        except Exception:
            pass

        # notify orchestrator to replicate this registration
        try:
            if self.on_update:
                self.on_update("add", {"topic": topic, "worker_id": getattr(connection, "worker_id", None)})
        except Exception:
            pass

    def unregister(self, connection):
        # collect topics this connection was registered for
        removed_topics = []
        for topic in list(self.workers.keys()):
            if connection in self.workers[topic]:
                try:
                    self.workers[topic].remove(connection)
                except ValueError:
                    pass
                removed_topics.append(topic)
        # remove from last_seen if present
        if connection in self.last_seen:
            del self.last_seen[connection]
        try:
            total = sum(len(v) for v in self.workers.values())
            set_workers_count(total)
        except Exception:
            pass

        # notify orchestrator to replicate this unregister for each removed topic
        try:
            if self.on_update and removed_topics:
                for topic in removed_topics:
                    self.on_update("remove", {"topic": topic, "worker_id": getattr(connection, "worker_id", None)})
        except Exception:
            pass

    def touch(self, connection):
        # update last seen timestamp for a connection
        self.last_seen[connection] = __import__("time").time()

    def register_remote(self, topic: str, worker: RemoteWorker):
        lst = self.remote_workers.setdefault(topic, [])
        # avoid duplicates by worker_id or host:port
        if any((w.worker_id and worker.worker_id and w.worker_id == worker.worker_id) or (w.host == worker.host and w.port == worker.port) for w in lst):
            return
        lst.append(worker)

    def unregister_remote(self, worker: RemoteWorker):
        for topic, lst in list(self.remote_workers.items()):
            self.remote_workers[topic] = [w for w in lst if not ((w.worker_id and worker.worker_id and w.worker_id == worker.worker_id) or (w.host == worker.host and w.port == worker.port))]

    def next_worker(self, topic):
        # prefer local workers
        workers = self.workers.get(topic)
        if workers:
            idx = self.counter.get(topic, 0)
            worker = workers[idx % len(workers)]
            self.counter[topic] = idx + 1
            return worker

        # fallback to remote workers metadata
        remotes = self.remote_workers.get(topic)
        if not remotes:
            return None

        idx = self.counter.get(topic, 0)
        remote_meta = remotes[idx % len(remotes)]
        self.counter[topic] = idx + 1
        return remote_meta

    def remove_stale(self, timeout: float):
        """Remove connections that have not been seen within `timeout` seconds."""
        import time

        now = time.time()
        stale = [conn for conn, ts in list(self.last_seen.items()) if now - ts > timeout]
        if not stale:
            return

        for conn in stale:
            # remove from all topic lists
            for topic in list(self.workers.keys()):
                if conn in self.workers[topic]:
                    try:
                        self.workers[topic].remove(conn)
                    except ValueError:
                        pass
            try:
                del self.last_seen[conn]
            except KeyError:
                pass

    def all_remote_workers(self):
        """Return a list of all remote workers in a serializable form."""
        out = []
        for topic, lst in self.remote_workers.items():
            for w in lst:
                out.append({"topic": topic, "node_id": w.node_id, "host": w.host, "port": w.port, "worker_id": w.worker_id})
        return out