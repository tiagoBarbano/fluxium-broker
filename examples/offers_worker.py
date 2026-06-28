import asyncio
import sys

from pathlib import Path

# ensure repo root is on sys.path when running from examples/
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from sdk.worker import Worker, subscribe
from sdk.monitoring import init_opentelemetry
init_opentelemetry(service_name="offers_worker_example")

@subscribe("offers.calculate")
async def calculate_offers(payload):
	vehicle_id = payload.get("vehicle_id")
	offers = [
		{"provider": "fast-insure", "price": 900 + (vehicle_id % 50)},
		{"provider": "safe-insure", "price": 950 + (vehicle_id % 30)},
	]
 
	return {"offers": offers}


async def main():
	w = Worker(worker_id="offers-1")
	w.register_handlers(sys.modules[__name__])

	print("Offers worker conectado")

	await w.run(host="localhost", port=9001)


if __name__ == "__main__":
	asyncio.run(main())
