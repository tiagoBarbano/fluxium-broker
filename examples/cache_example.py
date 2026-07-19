import asyncio
import json
from pathlib import Path
import sys

# ensure repo root on sys.path
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from sdk.client import Client
from sdk.client import Client

from sdk.monitoring import init_opentelemetry


async def main():
    client = Client()
    await client.connect("localhost", 9000)
    await client.hello(role="client")

    print("SET key=foo -> {value: 123}, ttl=2s")
    resp = await client.cache_set("foo", {"value": 123}, ttl=2)
    print(json.dumps({"cache_set": resp}))

    print("GET key=foo")
    resp = await client.cache_get("foo")
    print(json.dumps({"cache_get": resp}))

    print("sleep 3s to let TTL expire")
    await asyncio.sleep(3)

    print("GET key=foo after ttl")
    resp = await client.cache_get("foo")
    print(json.dumps({"cache_get_after_ttl": resp}))

    print("SET key=bar -> 'hello' (no ttl)")
    await client.cache_set("bar", "hello")
    print(json.dumps({"cache_get_bar": await client.cache_get("bar")}))

    print("DELETE key=bar")
    print(json.dumps({"cache_del_bar": await client.cache_del("bar")}))

    await client.close()


if __name__ == '__main__':
    asyncio.run(main())
