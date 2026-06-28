import asyncio
import sys
from pathlib import Path

# ensure repo root is on sys.path when running from examples/
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from sdk.worker import Worker, subscribe
# from sdk.monitoring import init_opentelemetry
# init_opentelemetry(service_name="pricing_worker_example")

@subscribe("pricing.calculate")
async def calculate_pricing(payload):
    vehicle_id = payload["vehicle_id"]
    premium = 1000 + (vehicle_id % 100)

    return {"premium": "Hello from pricing worker", "value": premium, "vehicle_id": vehicle_id}


async def main():
    w = Worker(worker_id="pricing-3")
    w.register_handlers(sys.modules[__name__])

    print("Pricing worker conectado")

    await w.run(host="localhost", port=9000)


if __name__ == "__main__":
    asyncio.run(main())