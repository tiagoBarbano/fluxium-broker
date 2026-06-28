import asyncio
import logging

import msgspec

from .orchestration import ClusterRegistry, GossipManager, OrchestratorClient

from .protocol import Envelope
from .registry import ServiceRegistry
from .pending import PendingRequests
from .nes_pending import NewPendingRequests
from .connection import Connection
from .constants import (
    HELLO,
    SUB,
    REQ,
    REP,
    PING,
    PONG,
    PUB,
    CACHE_SET,
    CACHE_GET,
    CACHE_DEL,
    QUEUE_PUB,
    QUEUE_CONSUME,
)
from collections import deque
import time
from .monitoring import (
    inc_counter,
    observe_queue,
    set_cache_size,
    )
from opentelemetry import trace
# from opentelemetry.propagate import extract
# from opentelemetry.propagate import inject


# def inject_tracing_headers():
#     carrier = {}
#     inject(carrier)
#     return carrier


# Acquire a tracer instance
tracer = trace.get_tracer(__name__)

logger = logging.getLogger("fluxium.broker")


class Broker:
    def __init__(self):
        self.tasks = []
        # cluster membership registry (peers)
        self.cluster_registry = ClusterRegistry()
        # service registry (local workers + remote metadata)
        self.registry = ServiceRegistry(on_update=self._on_registry_update)

        # orchestrator client uses both cluster membership and service registry
        self.cluster = OrchestratorClient(
            node_id="broker-1",
            host="127.0.0.1",
            port=9000,
            cluster_registry=self.cluster_registry,
            service_registry=self.registry,
        )

        self.gossip = GossipManager(self.cluster_registry)
        self.pending = PendingRequests()
        self.new_pending = NewPendingRequests()
        # simple in-memory cache: key -> (value, expiry_timestamp_or_none)
        self._cache: dict[str, tuple] = {}
        # in-memory queues: name -> { messages: deque, consumers: [conn], next: int }
        self._queues: dict[str, dict] = {}
        self.encoder = msgspec.msgpack.Encoder()
        self.decoder = msgspec.msgpack.Decoder(Envelope)
        self._cleanup_task = None
        self._metrics_task = None
        # enqueue queue metrics
        self.enqueue_count = 0
        self.total_queue_len = 0

        # ensure logging is configured so heartbeat logs are visible
        logging.basicConfig(level=logging.INFO)
        try:
            logger.setLevel(logging.INFO)
        except Exception:
            pass

    # @tracer.start_as_current_span("send")
    async def send(self, conn, envelope):
        raw = self.encoder.encode(envelope)
        size = len(raw).to_bytes(4, "big")
        payload = size + raw
        # if `conn` is a remote worker descriptor (has `remote` flag), open a connection to its broker
        try:
            if getattr(conn, "remote", False):
                try:
                    r, w = await asyncio.open_connection(conn.host, conn.port)
                    w.write(payload)
                    await w.drain()
                    try:
                        w.close()
                    except Exception:
                        pass
                    return
                except Exception:
                    logger.exception("failed to send to remote worker")
                    return
        except Exception:
            pass
        enqueue = getattr(conn, "enqueue_write", None)
        if enqueue is None:
            try:
                conn.write_queue = asyncio.Queue()

                async def _writer_loop_local():
                    try:
                        while True:
                            data = await conn.write_queue.get()
                            try:
                                conn.writer.write(data)
                                await conn.writer.drain()
                            except Exception:
                                break
                            finally:
                                try:
                                    conn.write_queue.task_done()
                                except Exception:
                                    pass
                    except asyncio.CancelledError:
                        return

                conn._writer_task = asyncio.create_task(_writer_loop_local())

                def _enqueue(data: bytes):
                    try:
                        conn.write_queue.put_nowait(data)
                    except Exception:
                        try:
                            asyncio.get_event_loop().run_until_complete(
                                conn.write_queue.put(data)
                            )
                        except Exception:
                            try:
                                conn.writer.write(data)
                            except Exception:
                                pass

                conn.enqueue_write = _enqueue
                enqueue = conn.enqueue_write
            except Exception:
                logger.exception(
                    "failed to create writer loop; falling back to direct write"
                )
                conn.writer.write(payload)
                await conn.writer.drain()
                return

        try:
            enqueue(payload)
        except Exception:
            try:
                conn.writer.write(payload)
                await conn.writer.drain()
            except Exception:
                logger.exception(
                    "direct write fallback failed for worker=%s",
                    getattr(conn, "worker_id", None),
                )
            return

    async def receive(self, conn):
        try:
            size = int.from_bytes(await conn.reader.readexactly(4), "big")
            data = await conn.reader.readexactly(size)
            return self.decoder.decode(data), data
        except asyncio.IncompleteReadError:
            return None, None
        except Exception:
            return None, None

    def _on_registry_update(self, action, data):
        # called synchronously from ServiceRegistry; schedule async client calls
        try:
            if action == "add":
                asyncio.create_task(self.cluster.register_worker(data))
            elif action == "remove":
                asyncio.create_task(self.cluster.unregister_worker(data))
        except Exception:
            pass

    async def handle(self, reader, writer):
        conn = Connection(reader, writer)
        try:
            while True:
                msg, raw = await self.receive(conn)
                if msg is None:
                    logger.debug("connection closed by remote (no data)")
                    break

                # If this message was forwarded from another broker, send ACK so forwarder
                # can consider delivery successful. ACK is sent before scheduling route.
                try:
                    forwarded = bool(msg.headers and msg.headers.get("forwarded"))
                except Exception:
                    forwarded = False

                if forwarded:
                    try:
                        writer.write(b'{"ack":"ok"}\n')
                        await writer.drain()
                    except Exception:
                        pass

                try:
                    asyncio.create_task(self.route(conn, msg, raw))
                except Exception:
                    logger.exception("error handling message, closing connection")
                    break
        finally:
            self.registry.unregister(conn)
            try:
                try:
                    await conn.close()
                except Exception:
                    pass
                writer.close()
                await writer.wait_closed()
            except ConnectionResetError:
                logger.debug("connection reset by peer while closing writer")
            except Exception:
                logger.exception("error closing writer")

    # @tracer.start_as_current_span("route")
    async def route(self, conn, msg, raw=None):
        if msg.op == HELLO:
            await self.handle_hello(conn, msg)
        elif msg.op == SUB:
            await self.handle_sub(conn, msg)
        elif msg.op == PUB:
            await self.handle_publish(conn, msg)
        elif msg.op in (CACHE_SET, CACHE_GET, CACHE_DEL):
            await self.handle_cache(conn, msg)
        elif msg.op in (QUEUE_PUB, QUEUE_CONSUME):
            await self.handle_queue(conn, msg, raw)
        elif msg.op == REQ:
            await self.handle_request(conn, msg, raw)
        elif msg.op == REP:
            await self.handle_reply(msg, raw)
        elif msg.op == PING:
            try:
                self.registry.touch(conn)
            except Exception:
                pass

            await self.send(conn, Envelope(op=PONG))

    async def start(self, cleanup_interval: float = 5.0, stale_timeout: float = 15.0):
        """Start background cleanup task. Call this once after the event loop is running."""
        if self._cleanup_task:
            return

        async def _cleanup_loop():
            try:
                import asyncio

                while True:
                    await asyncio.sleep(cleanup_interval)
                    try:
                        self.registry.remove_stale(stale_timeout)
                    except Exception:
                        logger.exception("error during registry cleanup")

                    try:
                        now = time.time()
                        to_del = [
                            k
                            for k, v in self._cache.items()
                            if v[1] is not None and v[1] <= now
                        ]
                        for k in to_del:
                            self._cache.pop(k, None)
                    except Exception:
                        logger.exception("error during cache cleanup")
            except asyncio.CancelledError:
                return

        self._cleanup_task = asyncio.create_task(_cleanup_loop())

    async def stop(self):
        if self._cleanup_task:
            self._cleanup_task.cancel()
            try:
                await self._cleanup_task
            except Exception:
                pass

    # @tracer.start_as_current_span("handle_hello")
    async def handle_hello(self, conn, msg):
        conn.role = msg.payload["role"]
        conn.worker_id = msg.payload.get("worker_id")

    # @tracer.start_as_current_span("handle_sub")
    async def handle_sub(self, conn, msg):
        self.registry.register(msg.topic, conn)
        conn.topics.add(msg.topic)

    # @tracer.start_as_current_span("handle_request")
    async def handle_request(self, conn, msg, raw=None):
        # await self.send(
        #     conn,
        #     Envelope(
        #         op=REP,
        #         correlation_id=msg.correlation_id,
        #         payload={"premium": 1000},
        #     )
        # )

        worker = self.registry.next_worker(msg.topic)

        if worker is None:
            await self.send(
                conn,
                Envelope(
                    op=REP,
                    correlation_id=msg.correlation_id,
                    payload={"error": "no_worker"},
                    # headers=inject_tracing_headers(),
                ),
            )
            return

        self.new_pending.register(
            msg.correlation_id,
            conn,
            timeout_seconds=5,
        )

        # If worker is remote, ensure the envelope contains origin routing info
        if getattr(worker, "remote", False):
            headers = msg.headers or {}
            try:
                headers.setdefault("origin_node", getattr(self, "node_id", None))
                headers.setdefault("origin_host", getattr(self, "host", "127.0.0.1"))
                headers.setdefault("origin_port", getattr(self, "port", None))
            except Exception:
                pass

            await self.send(
                worker,
                Envelope(
                    op=REQ,
                    topic=msg.topic,
                    correlation_id=msg.correlation_id,
                    payload=msg.payload,
                    headers=headers,
                ),
            )
        else:
            # local worker: prefer raw forwarding for performance
            if raw is not None:
                await self.send_raw(worker, raw)
            else:
                await self.send(
                    worker,
                    Envelope(
                        op=REQ,
                        topic=msg.topic,
                        correlation_id=msg.correlation_id,
                        payload=msg.payload,
                    ),
                )

    # @tracer.start_as_current_span("handle_reply")
    async def handle_reply(self, msg, raw=None):
        orig_conn = self.new_pending.pop(msg.correlation_id)

        if not orig_conn:
            # No local pending; maybe this reply must be forwarded back to origin broker
            headers = msg.headers or {}
            origin_host = headers.get("origin_host")
            origin_port = headers.get("origin_port")
            origin_node = headers.get("origin_node")

            # if origin is this node, nothing to do; otherwise forward
            if origin_host and origin_port and origin_node != getattr(self, "node_id", None):
                # Ensure we include forwarded header so origin will ack receipt.
                headers = msg.headers or {}
                headers["forwarded"] = True
                msg.headers = headers

                attempts = 3
                backoff = 0.1
                success = False

                for i in range(attempts):
                    try:
                        out = self.encoder.encode(msg)
                        size = len(out).to_bytes(4, "big")
                        payload = size + out

                        r, w = await asyncio.open_connection(origin_host, int(origin_port))
                        try:
                            w.write(payload)
                            await w.drain()
                            # wait for ack line
                            try:
                                line = await asyncio.wait_for(r.readline(), timeout=1.0)
                                if b'"ack":"ok"' in line:
                                    success = True
                                    try:
                                        w.close()
                                    except Exception:
                                        pass
                                    break
                            except Exception:
                                # no ack received; will retry
                                pass
                        finally:
                            try:
                                w.close()
                            except Exception:
                                pass

                    except Exception:
                        logger.exception("failed forwarding reply to origin broker (attempt %s)", i + 1)

                    await asyncio.sleep(backoff * (2 ** i))

                if not success:
                    logger.warning("giving up forwarding reply to origin %s:%s after %s attempts", origin_host, origin_port, attempts)

            return

        try:
            if raw is not None:
                await self.send_raw(orig_conn, raw)
            else:
                await self.send(orig_conn, msg)

        except Exception:
            logger.exception("failed forwarding reply")

    # #@tracer.start_as_current_span("handle_request")
    # async def handle_request(self, conn, msg, raw=None):
    #     worker = self.registry.next_worker(msg.topic)
    #     if worker is None:
    #         await self.send(
    #             conn,
    #             Envelope(
    #                 op=REP,
    #                 correlation_id=msg.correlation_id,
    #                 payload={"error": "no_worker"},
    #                 #headers=inject_tracing_headers(),
    #             ),
    #         )
    #         return

    #     future = asyncio.Future()
    #     self.pending.register(msg.correlation_id, future, conn)

    #     if raw is not None:
    #         await self.send_raw(worker, raw)
    #     else:
    #         worker_msg = Envelope(
    #             op=REQ,
    #             topic=msg.topic,
    #             correlation_id=msg.correlation_id,
    #             payload=msg.payload,
    #             #headers=inject_tracing_headers(),
    #         )

    #         await self.send(worker, worker_msg)
    #     try:
    #         await asyncio.wait_for(future, timeout=5)
    #         try:
    #             self.pending.pop(msg.correlation_id)
    #         except Exception:
    #             pass

    #     except asyncio.TimeoutError:
    #         orig_conn = self.pending.pop(msg.correlation_id)
    #         if orig_conn:
    #             await self.send(
    #                 orig_conn,
    #                 Envelope(
    #                     op=REP,
    #                     correlation_id=msg.correlation_id,
    #                     payload={"error": "timeout"},
    #                     #headers=inject_tracing_headers(),
    #                 ),
    #             )
    #         else:
    #             await self.send(
    #                 conn,
    #                 Envelope(
    #                     op=REP,
    #                     correlation_id=msg.correlation_id,
    #                     payload={"error": "timeout"},
    #                     #headers=inject_tracing_headers(),
    #                 ),
    #             )

    # #@tracer.start_as_current_span("handle_reply")
    # async def handle_reply(self, msg, raw=None):
    #     try:
    #         orig_conn = self.pending.set_result(msg.correlation_id, msg.payload)
    #     except Exception:
    #         orig_conn = None

    #     if orig_conn and raw is not None:
    #         try:
    #             await self.send_raw(orig_conn, raw)
    #         except Exception:
    #             logger.exception("failed to forward raw reply to original conn")

    # @tracer.start_as_current_span("handle_cache")
    async def handle_cache(self, conn, msg):
        try:
            if msg.op == CACHE_SET:
                key = msg.payload.get("key")
                value = msg.payload.get("value")
                ttl = msg.payload.get("ttl")
                expiry = None
                if ttl is not None:
                    expiry = time.time() + float(ttl)
                self._cache[key] = (value, expiry)
                await self.send(
                    conn,
                    Envelope(
                        op=REP,
                        correlation_id=msg.correlation_id,
                        payload={"ok": True},
                        # headers=inject_tracing_headers(),
                    ),
                )
                try:
                    set_cache_size(len(self._cache))
                except Exception:
                    pass

            elif msg.op == CACHE_GET:
                key = msg.payload.get("key")
                entry = self._cache.get(key)
                if not entry:
                    try:
                        inc_counter("cache_misses")
                    except Exception:
                        pass
                    await self.send(
                        conn,
                        Envelope(
                            op=REP,
                            correlation_id=msg.correlation_id,
                            payload={"ok": False, "value": None},
                            # headers=inject_tracing_headers(),
                        ),
                    )
                    return
                value, expiry = entry
                if expiry is not None and expiry <= time.time():
                    # expired
                    self._cache.pop(key, None)
                    try:
                        inc_counter("cache_misses")
                    except Exception:
                        pass
                    try:
                        set_cache_size(len(self._cache))
                    except Exception:
                        pass
                    await self.send(
                        conn,
                        Envelope(
                            op=REP,
                            correlation_id=msg.correlation_id,
                            payload={"ok": False, "value": None},
                            # headers=inject_tracing_headers(),
                        ),
                    )
                    return
                try:
                    inc_counter("cache_hits")
                except Exception:
                    pass
                await self.send(
                    conn,
                    Envelope(
                        op=REP,
                        correlation_id=msg.correlation_id,
                        payload={"ok": True, "value": value},
                        # headers=inject_tracing_headers(),
                    ),
                )

            elif msg.op == CACHE_DEL:
                key = msg.payload.get("key")
                existed = self._cache.pop(key, None) is not None
                await self.send(
                    conn,
                    Envelope(
                        op=REP,
                        correlation_id=msg.correlation_id,
                        payload={"ok": existed},
                        # headers=inject_tracing_headers(),
                    ),
                )
                try:
                    set_cache_size(len(self._cache))
                except Exception:
                    pass
        except Exception:
            logger.exception("error handling cache op")

    # @tracer.start_as_current_span("handle_queue")
    async def handle_queue(self, conn, msg, raw=None):
        try:
            # QUEUE_PUB: payload {queue: name, payload: ...}
            if msg.op == QUEUE_PUB:
                qname = msg.payload.get("queue")
                payload = msg.payload.get("payload")
                q = self._queues.setdefault(
                    qname, {"messages": deque(), "consumers": [], "next": 0}
                )
                # store message (as Envelope so we can send easily)
                envelope = Envelope(
                    op=PUB,
                    topic=qname,
                    payload=payload,
                    correlation_id=msg.correlation_id,
                    # headers=inject_tracing_headers(),
                )
                q["messages"].append(envelope)
                # try dispatch
                await self._dispatch_queue(qname)
                await self.send(
                    conn,
                    Envelope(
                        op=REP,
                        correlation_id=msg.correlation_id,
                        payload={"ok": True},
                        # headers=inject_tracing_headers(),
                    ),
                )
                try:
                    observe_queue(qname, len(q["messages"]), len(q["consumers"]))
                    inc_counter("queue_publishes")
                except Exception:
                    pass

            # QUEUE_CONSUME: register conn as consumer for queue
            elif msg.op == QUEUE_CONSUME:
                qname = msg.payload.get("queue")
                q = self._queues.setdefault(
                    qname, {"messages": deque(), "consumers": [], "next": 0}
                )
                if conn not in q["consumers"]:
                    q["consumers"].append(conn)
                # immediately try dispatch any queued messages
                await self._dispatch_queue(qname)
                await self.send(
                    conn,
                    Envelope(
                        op=REP,
                        correlation_id=msg.correlation_id,
                        payload={"ok": True},
                        # headers=inject_tracing_headers(),
                    ),
                )
                try:
                    observe_queue(qname, len(q["messages"]), len(q["consumers"]))
                except Exception:
                    pass
        except Exception:
            logger.exception("error handling queue op")

    # @tracer.start_as_current_span("dispatch_queue")
    async def _dispatch_queue(self, qname: str):
        q = self._queues.get(qname)
        if not q:
            return
        consumers = q["consumers"]
        if not consumers:
            return
        # dispatch messages to consumers round-robin
        while q["messages"] and consumers:
            envelope = q["messages"].popleft()
            # pick next consumer
            idx = q["next"] % len(consumers)
            consumer = consumers[idx]
            q["next"] = idx + 1
            try:
                await self.send(consumer, envelope)
                try:
                    observe_queue(qname, len(q["messages"]), len(consumers))
                except Exception:
                    pass
            except Exception:
                logger.exception(
                    "failed delivering queue message to consumer; removing consumer"
                )
                try:
                    consumers.remove(consumer)
                except Exception:
                    pass

    # @tracer.start_as_current_span("handle_publish")
    async def handle_publish(self, conn, msg):
        """Broadcast the published message to all subscribers of the topic."""
        topic = msg.topic
        workers = list(self.registry.workers.get(topic, []))
        if not workers:
            return

        for worker in workers:
            try:
                pub_msg = Envelope(
                    op=PUB,
                    topic=topic,
                    correlation_id=msg.correlation_id,
                    payload=msg.payload,
                    # headers=inject_tracing_headers(),
                )
                await self.send(worker, pub_msg)
            except Exception:
                logger.exception(
                    "error broadcasting to worker %s",
                    getattr(worker, "worker_id", None),
                )

    # @tracer.start_as_current_span("send_raw")
    async def send_raw(self, conn, raw: bytes):
        """Send pre-encoded msgpack bytes (no re-encoding)."""
        size = len(raw).to_bytes(4, "big")
        payload = size + raw

        enqueue = getattr(conn, "enqueue_write", None)
        if enqueue is None:
            try:
                conn.write_queue = asyncio.Queue()

                async def _writer_loop_local():
                    try:
                        while True:
                            data = await conn.write_queue.get()
                            try:
                                conn.writer.write(data)
                                await conn.writer.drain()
                            except Exception:
                                break
                            finally:
                                try:
                                    conn.write_queue.task_done()
                                except Exception:
                                    pass
                    except asyncio.CancelledError:
                        return

                conn._writer_task = asyncio.create_task(_writer_loop_local())

                def _enqueue(data: bytes):
                    try:
                        conn.write_queue.put_nowait(data)
                    except Exception:
                        try:
                            asyncio.get_event_loop().run_until_complete(
                                conn.write_queue.put(data)
                            )
                        except Exception:
                            try:
                                conn.writer.write(data)
                            except Exception:
                                pass

                conn.enqueue_write = _enqueue
                enqueue = conn.enqueue_write
            except Exception:
                logger.exception(
                    "failed to create writer loop; falling back to direct write"
                )
                conn.writer.write(payload)
                await conn.writer.drain()
                return

        try:
            enqueue(payload)
        except Exception:
            try:
                conn.writer.write(payload)
                await conn.writer.drain()
            except Exception:
                logger.exception(
                    "direct write fallback failed for worker=%s",
                    getattr(conn, "worker_id", None),
                )
            return

    async def startup(self, msg: dict, orchestrator_host: str | None = None, orchestrator_port: int | None = None):

        # store identity for reply routing
        try:
            self.node_id = msg.get("node_id")
            self.host = msg.get("host")
            self.port = msg.get("port")
        except Exception:
            self.node_id = None
            self.host = None
            self.port = None

        # connect to orchestrator (allow overriding host/port for tests)
        if orchestrator_host is None and orchestrator_port is None:
            await self.cluster.connect()
        else:
            host = orchestrator_host or "127.0.0.1"
            port = orchestrator_port or 9100
            await self.cluster.connect(host=host, port=port)

        await self.cluster.register(msg=msg)

        self.tasks.append(asyncio.create_task(self.cluster.heartbeat_loop()))
        self.tasks.append(asyncio.create_task(self.cluster.sync_loop()))
        self.tasks.append(asyncio.create_task(self.gossip.gossip_loop()))

    async def shutdown(self):

        for task in self.tasks:
            task.cancel()

        await asyncio.gather(
            *self.tasks,
            return_exceptions=True
        )

        await self.cluster.unregister()
        await self.cluster.close()