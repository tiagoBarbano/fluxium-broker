import asyncio
import json
from pathlib import Path
import sys

# ensure repo root on sys.path
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from sdk.client import Client

async def main():
    client = Client()
    await client.connect("localhost", 9000)
    await client.hello(role="publisher")

    for i in range(100):
        payload = {"msg": f"hello {i}", "index": i}
        await asyncio.gather(
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload), 
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            client.publish("news.sports", payload),
            )
        print(json.dumps({"published": i, "payload": payload}))
        await asyncio.sleep(0.1)

    await client.close()

if __name__ == '__main__':
    asyncio.run(main())
