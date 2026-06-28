import asyncio
import json
from pathlib import Path
import sys


# ensure repo root on sys.path
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from broker.protocol import Envelope
from sdk.client import Client
from sdk.monitoring import init_opentelemetry

from opentelemetry import trace

init_opentelemetry(service_name="queue_consumer_example")
tracer = trace.get_tracer(__name__)


async def handler(payload: Envelope):
    header = payload.get("header", {})
    with tracer.start_as_current_span("queue_consume_handler", context=header):
        print(json.dumps({"consumer_received": payload}))


async def main():

    client = Client()
    await client.connect("localhost", 9000)
    await client.hello(role="consumer")

    # register local handler and send queue_consume request
    await client.queue_consume("test-queue", handler)

    # keep running
    print("consumer registered for queue 'test-queue'")
    try:
        while True:
            await asyncio.sleep(3600)
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    asyncio.run(main())
