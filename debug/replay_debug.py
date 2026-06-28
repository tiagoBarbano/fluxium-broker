import asyncio
import os
import time
from broker.broker import Broker
from broker.orchestration import Orchestrator

async def main():
    fname = ".registry_updates_broker-1.jsonl"
    try:
        os.remove(fname)
    except Exception:
        pass

    broker = Broker()
    server = await asyncio.start_server(broker.handle, host="127.0.0.1", port=0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        from sdk.transport import encode_envelope
        from sdk.protocol import Envelope
        from broker.constants import HELLO, SUB

        async def worker_sim():
            r, w = await asyncio.open_connection('127.0.0.1', port)
            w.write(encode_envelope(Envelope(op=HELLO, payload={'role': 'worker', 'worker_id': 'w-replay-1'})))
            await w.drain()
            w.write(encode_envelope(Envelope(op=SUB, topic='replay-topic')))
            await w.drain()
            await asyncio.sleep(0.2)
            w.close()
            await w.wait_closed()

        wt = asyncio.create_task(worker_sim())
        await asyncio.sleep(0.2)
        print('PERSISTED FILE EXISTS:', os.path.exists(fname))
        if os.path.exists(fname):
            with open(fname, 'r') as f:
                print('BEFORE FLUSH CONTENT:\n', f.read())

        orchestrator = Orchestrator()
        cleanup_task = asyncio.create_task(orchestrator.cleanup_loop())
        orch_server = await asyncio.start_server(orchestrator.handle, host='127.0.0.1', port=0)
        orch_port = orch_server.sockets[0].getsockname()[1]

        async with orch_server:
            msg = {"node_id": "broker-1", "host": "127.0.0.1", "port": port}
            await broker.startup(msg, orchestrator_host='127.0.0.1', orchestrator_port=orch_port)
            await asyncio.sleep(0.5)
            print('AFTER FLUSH - FILE EXISTS:', os.path.exists(fname))
            if os.path.exists(fname):
                with open(fname, 'r') as f:
                    print('AFTER FLUSH CONTENT:\n', f.read())
            state = await orchestrator.registry_state()
            print('ORCH STATE:', state)

        cleanup_task.cancel()
        await wt

asyncio.run(main())
