Fluxium Broker
================

Minimal TCP-based broker for routing requests to subscribed workers.

Purpose
-------
- Provide a simple broker that accepts framed msgpack `Envelope` messages.
- Route requests (op=REQ) to workers subscribed to a topic and return replies (op=REP).

Protocol (Envelope)
--------------------
- `op` (int): operation code. Known values: HELLO=1, SUB=2, REQ=3, REP=4, PING=5, PONG=6
- `topic` (str|None): topic name for SUB/REQ
- `correlation_id` (str|None): id to correlate request/reply
- `payload` (dict|None): message body

Framing
-------
Each message is msgpack-encoded and prefixed with a 4-byte big-endian length.

Quick start
-----------
Run the broker:

```bash
python -m main
```

Example (pseudo):

- A worker connects and sends HELLO with role `worker` and then SUB for topic `sum`.
- A client connects and sends REQ for topic `sum` with a payload. The broker forwards the request
  to a worker and relays the REP back to the client.

SDK
---
This repo includes a small `sdk/` providing an async `Client` helper for connecting to the broker.

Decorator-based worker handlers
-------------------------------
Use `@subscribe("topic")` to mark async functions as handlers, and `Worker.register_handlers(module)`
to register them. See `sdk/worker.py` for the `Worker` helper.

Example:

```python
from sdk import subscribe, Worker

@subscribe("sum")
async def handle_sum(payload):
  return {"result": sum(payload["values"]) }

if __name__ == "__main__":
  import handlers_module  # module where handlers live
  w = Worker(worker_id="worker-1")
  w.register_handlers(handlers_module)
  import asyncio
  asyncio.run(w.run())
```

Testing
-------
Unit tests live under `tests/` and use `pytest`.
