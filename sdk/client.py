import asyncio
import random
import uuid
import logging
from typing import Callable
from itertools import cycle

from .protocol import Envelope
from .transport import encode_envelope, read_envelope
from .constants import (
    CACHE_SET,
    CACHE_GET,
    CACHE_DEL,
    QUEUE_PUB,
    QUEUE_CONSUME,
    SUB,
    HELLO,
    REQ,
    REP,
    PUB,
    PONG,
)
from opentelemetry import trace
from opentelemetry.propagate import inject

def inject_tracing_headers():
    carrier = {}
    inject(carrier)
    return carrier

# Acquire a tracer instance
tracer = trace.get_tracer(__name__)


logger = logging.getLogger("fluxium.sdk.client")

BROKERS = [
    ("localhost", 9000),
    ("localhost", 9001),
    ("localhost", 9002),
]

class Client:
    def __init__(self):
        self.reader = None
        self.writer = None
        self._pending = {}
        self._reader_task = None
        self._queue_handlers: dict[str, Callable] = {}
        # outbound write queue and writer task for async non-blocking writes
        self._write_queue: "asyncio.Queue[bytes]" | None = None
        self._writer_task = None

    async def connect(self, host: str | None = None, port: int | None = None):
        # Allow explicit host/port for tests and single-broker setups.
        # If not provided, choose one broker from the configured pool.
        if host is None or port is None:
            host, port = random.choice(BROKERS) #next(broker_pool)
        print(f"Connecting to broker at {host}:{port}...")
        self.reader, self.writer = await asyncio.open_connection(host, port)
        self._reader_task = asyncio.create_task(self._read_loop())
        # start writer queue
        self._write_queue = asyncio.Queue(maxsize=1000)
        self._writer_task = asyncio.create_task(self._write_loop())

    async def close(self):
        if self.writer:
            # flush and stop writer task
            try:
                if self._write_queue is not None:
                    await self._write_queue.join()
            except Exception:
                pass
            try:
                if self._writer_task:
                    self._writer_task.cancel()
                    await self._writer_task
            except Exception:
                pass
            try:
                self.writer.close()
                await self.writer.wait_closed()
            except Exception:
                pass
        if self._reader_task:
            self._reader_task.cancel()

    @tracer.start_as_current_span("hello")
    async def hello(self, role: str, worker_id: str | None = None):
        
        env = Envelope(op=HELLO, payload={"role": role, "worker_id": worker_id})
        await self._enqueue_write(encode_envelope(env))

    @tracer.start_as_current_span("subscribe")
    async def subscribe(self, topic: str, payload: dict | None = None):
        env = Envelope(op=SUB, topic=topic, payload=payload)
        await self._enqueue_write(encode_envelope(env))

    @tracer.start_as_current_span("request")
    async def request(self, topic: str, payload: dict, timeout: float = 60.0) -> dict:
        corr = uuid.uuid4().hex
        carrier = inject_tracing_headers()
        env = Envelope(op=REQ, topic=topic, correlation_id=corr, payload=payload, headers=carrier)
        fut = asyncio.get_event_loop().create_future()
        self._pending[corr] = fut
        await self._enqueue_write(encode_envelope(env))

        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending.pop(corr, None)

    async def _read_loop(self):
        try:
            while True:
                env = await read_envelope(self.reader)
                if env.op == REP and env.correlation_id:
                    fut = self._pending.get(env.correlation_id)
                    if fut and not fut.done():
                        fut.set_result(env.payload)
                elif env.op == PUB and env.topic:
                    handler = self._queue_handlers.get(env.topic)
                    if handler:
                        try:
                            asyncio.create_task(handler(env.payload))
                        except Exception:
                            logger.exception("queue handler error")
        except asyncio.CancelledError:
            return
        except asyncio.IncompleteReadError:
            # remote closed stream, exit reader loop quietly
            return
        except Exception as exc:
            logger.exception("reader loop error: %s", exc)
            for fut in list(self._pending.values()):
                if not fut.done():
                    fut.set_exception(exc)

    @tracer.start_as_current_span("enqueue_write")
    async def _enqueue_write(self, data: bytes):
        """Put data into outbound queue. Applies backpressure when queue is full."""
        if self._write_queue is None:
            # fallback to direct write
            self.writer.write(data)
            await self.writer.drain()
            return

        await self._write_queue.put(data)

    async def _write_loop(self):
        try:
            while True:
                data = await self._write_queue.get()
                try:
                    self.writer.write(data)
                    await self.writer.drain()
                except Exception as exc:
                    # on error, rethrow to pending futures
                    logger.exception("writer loop error: %s", exc)
                    # fail all pending futures
                    for fut in list(self._pending.values()):
                        if not fut.done():
                            fut.set_exception(exc)
                    break
                finally:
                    try:
                        self._write_queue.task_done()
                    except Exception:
                        pass
        except asyncio.CancelledError:
            return

    @tracer.start_as_current_span("publish")
    async def publish(self, topic: str, payload: dict):
        """Publish a message to a topic (fire-and-forget)."""
        env = Envelope(op=PUB, topic=topic, payload=payload, headers=inject_tracing_headers())
        await self._enqueue_write(encode_envelope(env))

    @tracer.start_as_current_span("cache_set")
    async def cache_set(
        self, key: str, value, ttl: float | None = None, timeout: float = 5.0
    ):
        corr = uuid.uuid4().hex
        env = Envelope(
            op=CACHE_SET,
            correlation_id=corr,
            payload={"key": key, "value": value, "ttl": ttl},
            headers=inject_tracing_headers(),
        )
        fut = asyncio.get_event_loop().create_future()
        self._pending[corr] = fut
        await self._enqueue_write(encode_envelope(env))
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending.pop(corr, None)

    @tracer.start_as_current_span("cache_get")
    async def cache_get(self, key: str, timeout: float = 5.0):
        corr = uuid.uuid4().hex
        env = Envelope(op=CACHE_GET, correlation_id=corr, payload={"key": key}, headers=inject_tracing_headers())
        fut = asyncio.get_event_loop().create_future()
        self._pending[corr] = fut
        await self._enqueue_write(encode_envelope(env))
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending.pop(corr, None)

    @tracer.start_as_current_span("cache_del")
    async def cache_del(self, key: str, timeout: float = 5.0):
        corr = uuid.uuid4().hex
        env = Envelope(op=CACHE_DEL, correlation_id=corr, payload={"key": key}, headers=inject_tracing_headers())
        fut = asyncio.get_event_loop().create_future()
        self._pending[corr] = fut
        await self._enqueue_write(encode_envelope(env))
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending.pop(corr, None)

    @tracer.start_as_current_span("queue_publish")
    async def queue_publish(self, queue: str, payload: dict, timeout: float = 5.0):
        corr = uuid.uuid4().hex
        carrier = inject_tracing_headers()
        env = Envelope(
            op=QUEUE_PUB,
            correlation_id=corr,
            payload={"queue": queue, "payload": payload},
            headers=carrier,
        )
        fut = asyncio.get_event_loop().create_future()
        self._pending[corr] = fut
        await self._enqueue_write(encode_envelope(env))
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending.pop(corr, None)

    @tracer.start_as_current_span("queue_consume")
    async def queue_consume(self, queue: str, handler: Callable):
        """Register as a consumer for a named queue. Handler is an async callable that receives payload."""
        # register local handler
        self._queue_handlers[queue] = handler
        carrier = inject_tracing_headers()
        corr = uuid.uuid4().hex
        env = Envelope(
            op=QUEUE_CONSUME,
            correlation_id=corr,
            payload={"queue": queue},
            headers=carrier,
        )
        # fire-and-forget registration; we won't wait for reply here
        await self._enqueue_write(encode_envelope(env))
