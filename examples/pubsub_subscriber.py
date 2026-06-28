import asyncio
import json
from pathlib import Path
import sys

# ensure repo root on sys.path
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from sdk.worker import Worker, subscribe

@subscribe("news.sports")
async def handle_news(payload):
    print(json.dumps({"subscriber": "sub1", "payload": payload}))

async def main():
    w = Worker(worker_id="subscriber-1")
    w.register_handlers(sys.modules[__name__])
    await w.run()

if __name__ == '__main__':
    asyncio.run(main())
