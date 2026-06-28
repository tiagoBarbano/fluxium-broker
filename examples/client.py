import argparse
import asyncio
from pathlib import Path
import sys
import time
import json
from opentelemetry import trace

# Acquire a tracer instance
tracer = trace.get_tracer(__name__)
# ensure repo root is on sys.path when running from examples/
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


from sdk.client import Client

# from sdk.monitoring import init_opentelemetry

# init_opentelemetry(service_name="request_reply_example")


# @tracer.start_as_current_span("single_request")
async def single_request(vehicle_id: int = 0):
    client = await conn()
    start = time.perf_counter()
    for _ in range(1):
        resp = await asyncio.gather(
            client.request("pricing.calculate", {"vehicle_id": vehicle_id}),
            client.request("offers.calculate", {"vehicle_id": vehicle_id}),
        )
    latency_ms = (time.perf_counter() - start) * 1000
    print(
        json.dumps(
            {"vehicle_id": vehicle_id, "latency_ms": latency_ms, "response": resp}
        )
    )
    await client.close()

# @tracer.start_as_current_span("connection")
async def conn():
    client = Client()
    await client.connect()
    return client


async def bench(total_requests: int, concurrency: int):
    class BenchmarkClient:
        def __init__(self):
            self.latencies: list[float] = []
            self.responses = 0

        async def request(self, client: Client, topic: str, payload: dict):
            start = time.perf_counter()
            await client.request(topic, payload)
            latency_ms = (time.perf_counter() - start) * 1000
            self.latencies.append(latency_ms)
            self.responses += 1

    client = Client()
    await client.connect()
    # await client.hello(role="client")

    bench = BenchmarkClient()
    semaphore = asyncio.Semaphore(concurrency)

    async def run_request(i):
        async with semaphore:
            await bench.request(client, "pricing.calculate", {"vehicle_id": i})

    print(f"Iniciando benchmark ({total_requests} requests)...")
    start = time.perf_counter()

    await asyncio.gather(*[run_request(i) for i in range(total_requests)])

    elapsed = time.perf_counter() - start

    await client.close()

    latencies = sorted(bench.latencies)

    p50 = latencies[int(len(latencies) * 0.50)]
    p95 = latencies[int(len(latencies) * 0.95)]
    p99 = latencies[int(len(latencies) * 0.99)]

    throughput = total_requests / elapsed

    print()
    print("========== RESULTADO ==========")
    print(f"Requests: {total_requests}")
    print(f"Concorrência: {concurrency}")
    print(f"Tempo total: {elapsed:.3f}s")
    print(f"Throughput: {throughput:.0f} req/s")
    print()
    print(f"P50: {p50:.3f} ms")
    print(f"P95: {p95:.3f} ms")
    print(f"P99: {p99:.3f} ms")
    print(f"MAX: {max(latencies):.3f} ms")


def parse_args():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd")

    single = sub.add_parser("single", help="Send a single request and exit")
    single.add_argument("vehicle_id", type=int, nargs="?", default=0)

    runb = sub.add_parser("bench", help="Run benchmark (original mode)")
    runb.add_argument("total", type=int, nargs="?", default=100000)
    runb.add_argument("concurrency", type=int, nargs="?", default=50)

    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    if args.cmd == "bench":
        asyncio.run(bench(args.total, args.concurrency))
    else:
        # default behavior: single request
        vid = getattr(args, "vehicle_id", 0)
        asyncio.run(single_request(int(vid)))
