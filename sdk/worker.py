import asyncio
import logging
from typing import Callable
import os

from .client import Client
from .protocol import Envelope
from .transport import encode_envelope, read_envelope
from .constants import REQ, REP, PONG, SUB, PUB
from opentelemetry import trace
from opentelemetry.propagate import extract, inject


def inject_tracing_headers():
    carrier = {}
    inject(carrier)
    return carrier


# Acquire a tracer instance
tracer = trace.get_tracer(__name__)

logger = logging.getLogger("fluxium.sdk.worker")


def subscribe(topic: str):
    """Decorator to mark an async function as a handler for `topic`.

    Usage:

            @subscribe("sum")
            async def handle(payload):
                    return {"result": sum(payload["values"]) }

    The decorator attaches `_fluxium_topic` attribute to the function.
    """

    def _decor(fn: Callable):
        setattr(fn, "_fluxium_topic", topic)
        return fn

    return _decor


class Worker(Client):
    """Simple worker helper that registers decorated handlers and runs a loop to
    receive requests and reply.
    """

    def __init__(
        self, worker_id: str | None = None, heartbeat_logging: bool | None = None
    ):
        super().__init__()
        self.worker_id = worker_id
        self._handlers: dict[str, Callable] = {}
        self._write_lock = asyncio.Lock()

    async def connect(self, host="127.0.0.1", port=9000):
        """Open connection without starting the client's background reader.

        Worker uses synchronous reads in `run`, so avoid creating the
        _client._reader_task` to prevent two coroutines reading the same stream.
        """
        self.reader, self.writer = await asyncio.open_connection(host, port)

    @tracer.start_as_current_span("register_handlers")
    def register_handlers(self, module):
        """Scan a module and register functions annotated with `@subscribe`."""
        for name in dir(module):
            obj = getattr(module, name)
            topic = getattr(obj, "_fluxium_topic", None)
            if topic:
                self._handlers[topic] = obj

    async def run(self, host="localhost", port=9000):
        await self.connect(host=host, port=port)
        # send HELLO so broker knows this connection's role and worker_id
        await self.hello(role="worker", worker_id=self.worker_id)

        for topic in self._handlers:
            await self.subscribe(topic)

        self._ping_task = asyncio.create_task(self._ping_loop())

        try:
            while True:
                try:
                    env = await self._read_one()
                except asyncio.IncompleteReadError:
                    break
                if env.op == REQ and env.topic in self._handlers:
                    handler = self._handlers[env.topic]
                    asyncio.create_task(self._handle_and_reply(handler, env))
                elif env.op == PUB and env.topic in self._handlers:
                    handler = self._handlers[env.topic]
                    asyncio.create_task(self._handle_and_subscriber(handler, env))
                elif env.op == PONG:
                    continue
        except asyncio.CancelledError:
            return
        finally:
            try:
                self._ping_task.cancel()
            except Exception:
                pass

    async def _read_one(self):
        return await read_envelope(self.reader)

    # @tracer.start_as_current_span("handle_and_reply")
    async def _handle_and_reply(self, handler, env: Envelope):
        ctx = extract(env.headers or {})
        with tracer.start_as_current_span( "_handle_and_reply", context=ctx) as span:                    
            try:
                try:
                     result = await handler(env.payload) 
                except Exception:
                    logger.exception("handler error")
                    result = {"error": "handler_error"}
    
                rep = Envelope(
                    op=REP,
                    correlation_id=env.correlation_id,
                    payload=result,
                    headers=inject_tracing_headers(),
                )
                data = encode_envelope(rep)
                async with self._write_lock:
                    self.writer.write(data)
                    await self.writer.drain()
    
            except asyncio.CancelledError:
                return
            except Exception:
                logger.exception("error replying from handler")

    @tracer.start_as_current_span("handle_and_subscriber")
    async def _handle_and_subscriber(self, handler, env: Envelope):
        try:
            try:
                _ = await handler(env.payload)
            except Exception:
                logger.exception("handler error")

        except asyncio.CancelledError:
            return
        except Exception:
            logger.exception("error handling subscriber")

    @tracer.start_as_current_span("ping_loop")
    async def _ping_loop(self, interval: float = 60.0):
        from .constants import PING

        try:
            while True:
                await asyncio.sleep(interval)
                try:
                    env = Envelope(op=PING)
                    self.writer.write(encode_envelope(env))
                    await self.writer.drain()
                except Exception:
                    # if write fails, break so outer loop can handle connection issues
                    break
        except asyncio.CancelledError:
            return
