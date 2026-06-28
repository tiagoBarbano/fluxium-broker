# Fluxium Broker — Project Overview

## Abstract

Fluxium Broker is a small asyncio-based message broker and SDK implemented as a learning project. It explores patterns for high-throughput request/reply and pub/sub workloads using Python 3's asyncio, msgpack serialization, and per-connection write offloading. The project demonstrates: worker registration and round-robin dispatch, heartbeat/health checks, write-queue offloading to avoid blocking on `drain()`, reply-raw forwarding to remove broker re-encoding, an in-memory cache (set/get/del with TTL), and an in-memory message queue (publish/consume).

## Motivation

The goal is to prototype how a lightweight broker can route work to many workers without becoming the CPU bottleneck. The project experiments with minimizing work on the hot path by offloading IO, avoiding unnecessary (de)serialization, and providing primitives (cache, queues) useful for building distributed demos.

## Components

- Broker: [broker/server.py](broker/server.py) and [broker/broker.py](broker/broker.py)
- SDK client: [sdk/client.py](sdk/client.py)
- SDK worker: [sdk/worker.py](sdk/worker.py)
- Examples: [examples/cache_example.py](examples/cache_example.py), [examples/queue_publisher_example.py](examples/queue_publisher_example.py), [examples/queue_consumer_example.py](examples/queue_consumer_example.py), plus pub/sub examples.

## Protocol Overview

Messages are encoded with msgpack into an `Envelope` (see [broker/protocol.py](broker/protocol.py)). Supported ops include:

- `HELLO` — identify role (client/worker) and optional worker id.
- `REQ` / `REP` — request/reply between client and worker (broker routes REQ to workers and REP back to origin).
- `PUB` — publish for pub/sub and in-memory queue deliveries.
- `PING` / `PONG` — heartbeat for worker liveness.
- `CACHE_SET`, `CACHE_GET`, `CACHE_DEL` — in-memory cache operations implemented in-broker.
- `QUEUE_PUB`, `QUEUE_CONSUME` — in-memory queue operations (publish to queue, register consumer).

See [broker/constants.py](broker/constants.py) for the op codes.

## Key Design Decisions

- Per-connection write queues: each connection gets a `write_queue` and a `_writer_loop` task. The broker enqueues outgoing bytes to avoid awaiting `drain()` in the hot path.
- Reply-raw forwarding: when a client sends a `REQ`, the broker forwards the original raw msgpack bytes to the selected worker (using `send_raw`) so the broker doesn't re-encode.
- Pending requests store the original client connection so replies can be forwarded raw back to the client, eliminating broker-side decode/encode work.
- Heartbeat and stale worker removal: broker periodically touches registered workers and removes stale entries.
- Cache and queue are kept in memory for simplicity and performance; TTL cleanup runs in the broker's cleanup loop.

## Implementation Highlights

- Writer loop creation: implemented lazily on first send but can be forced at accept time to avoid fallback writes.
- Pending requests (`broker/pending.py`) store both a Future and the client's `Connection` object so replies forward end-to-end.
- Cache: `broker/broker.py` implements a simple dict mapping `key -> (value, expiry)`. TTL is optional. Cleanup occurs on the broker's periodic task.
- In-memory queue: queues are stored as `deque`s with a list of registered consumers. Publishing appends messages and attempts immediate dispatch; consumers receive messages round-robin.

## How to run the examples

1. Start the broker:

```bash
python broker/server.py
```

2. Cache demo (set/get/delete + TTL):

```bash
python examples/cache_example.py
```

3. Queue demo:

Start a consumer in one terminal:

```bash
python examples/queue_consumer_example.py
```

Then publish messages from another terminal:

```bash
python examples/queue_publisher_example.py
```

4. Pub/Sub examples are available at `examples/pubsub_publisher.py` and `examples/pubsub_subscriber.py`.

## Observations & Benchmarks

- Early testing showed the broker becoming CPU bound when re-encoding messages and awaiting `drain()` on the hot path.
- Offloading writes to per-connection writer tasks and forwarding raw replies reduced CPU usage on the broker, moving work toward worker processes.
- Real-world systems should avoid in-memory queues and caches for persistence and scalability; this project uses in-memory versions for exploration and testing.

## Limitations

- Persistence: cache and queues live in-process and are lost on restart.
- Durability / ack semantics: queues do not provide persistence, acknowledgements, or retries.
- Concurrency: the broker is single-process; scaling requires sharding or a persistent backend.
- Security: no authentication or encryption; do not expose publicly.

## Next Steps (ideas)

- Add persistent storage for queues (e.g., file-backed WAL or external broker).
- Add consumer acknowledgement and redelivery semantics.
- Add metrics and tracing for per-path latency and queue depth.
- Add tests for cache TTL, queue ordering, and failure modes.
- Improve writer loop lifecycle to always create on accept to avoid fallback synchronous writes.

## Where to look in code

- Broker core: [broker/broker.py](broker/broker.py)
- Connection writer: [broker/connection.py](broker/connection.py)
- Pending request routing: [broker/pending.py](broker/pending.py)
- SDK client: [sdk/client.py](sdk/client.py)
- SDK worker: [sdk/worker.py](sdk/worker.py)
- Examples: [examples/](examples/)

---

If you'd like, I can:

- run the demo examples and paste their output here,
- add a short tutorial section with step-by-step commands and expected output,
- expand the article with diagrams or benchmark charts.

What would you like next?

## Demo output (captured)

The following output was captured running the broker, a queue consumer, a queue publisher, and the cache demo.

Queue publisher output:

```
{"published": 0, "resp": {"ok": true}}
{"published": 1, "resp": {"ok": true}}
{"published": 2, "resp": {"ok": true}}
{"published": 3, "resp": {"ok": true}}
{"published": 4, "resp": {"ok": true}}
{"published": 5, "resp": {"ok": true}}
{"published": 6, "resp": {"ok": true}}
{"published": 7, "resp": {"ok": true}}
{"published": 8, "resp": {"ok": true}}
{"published": 9, "resp": {"ok": true}}
```

Queue consumer output (received messages):

```
consumer registered for queue 'test-queue'
{"consumer_received": {"i": 0, "text": "message 0"}}
{"consumer_received": {"i": 2, "text": "message 2"}}
{"consumer_received": {"i": 4, "text": "message 4"}}
{"consumer_received": {"i": 6, "text": "message 6"}}
{"consumer_received": {"i": 8, "text": "message 8"}}
```

Cache demo output:

```
SET key=foo -> {value: 123}, ttl=2s
{"cache_set": {"ok": true}}
GET key=foo
{"cache_get": {"ok": true, "value": {"value": 123}}}
sleep 3s to let TTL expire
GET key=foo after ttl
{"cache_get_after_ttl": {"ok": false, "value": null}}
SET key=bar -> 'hello' (no ttl)
{"cache_get_bar": {"ok": true, "value": "hello"}}
DELETE key=bar
{"cache_del_bar": {"ok": true}}
```
