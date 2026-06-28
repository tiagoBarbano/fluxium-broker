import argparse
import gc
import signal
import asyncio

import uvloop

from broker.broker import Broker
from broker.monitoring import init_opentelemetry, init_prometheus

gc.disable()
asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())

broker = Broker()


parser = argparse.ArgumentParser()

parser.add_argument(
    "--port",
    type=int,
    default=9000
)

parser.add_argument(
    "--node-id",
    default=None
)

args = parser.parse_args()
    
PORT = args.port
NODE_ID = args.node_id

async def shutdown(server: asyncio.Server):
    print("Iniciando shutdown...")
    server.close()
    await server.wait_closed()

    if hasattr(broker, "close"):
        await broker.close()

    print("Shutdown concluído")


async def main():
    msg = { "node_id": NODE_ID, "host": "0.0.0.0", "port": PORT }
    await broker.startup(msg)
    
    server = await asyncio.start_server(
        broker.handle,
        host="0.0.0.0",
        port=PORT,    
    )

    # init_prometheus(port=8000)
    # init_opentelemetry("fluxium-broker")

    print(f"broker listening :PORT{PORT} || NODE_ID:{NODE_ID}")

    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()

    def signal_handler():
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, signal_handler)

    await stop_event.wait()

    await shutdown(server)


if __name__ == "__main__":
    asyncio.run(main())