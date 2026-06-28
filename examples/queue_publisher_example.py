import asyncio
import json
from pathlib import Path
import sys
# ensure repo root on sys.path
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from sdk.client import Client
from sdk.monitoring import init_opentelemetry

init_opentelemetry(service_name="queue_publisher_example")

async def main():
    client = Client()
    await client.connect("localhost", 9000)
    await client.hello(role="publisher")

    for i in range(1):
        payload = {"i": i, "text": f"message {i}"}
        resp = await client.queue_publish("test-queue", payload)
        print(json.dumps({"published": i, "resp": resp}))
        # await asyncio.sleep(0.1)

    await client.close()


if __name__ == '__main__':
    asyncio.run(main())
