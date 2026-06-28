import asyncio
import os
import time

from broker.broker import Broker
from broker.orchestration import Orchestrator


def test_orchestrator_replay():
    async def scenario():
        # ensure persisted file removed before test
        fname = ".registry_updates_broker-1.jsonl"
        try:
            os.remove(fname)
        except Exception:
            pass

        broker = Broker()
        server = await asyncio.start_server(broker.handle, host="127.0.0.1", port=0)
        port = server.sockets[0].getsockname()[1]

        async with server:
            # simulate a low-level worker that HELLOs and SUBscribes
            from sdk.transport import encode_envelope, read_envelope
            from sdk.protocol import Envelope
            from broker.constants import HELLO, SUB

            async def worker_sim():
                r, w = await asyncio.open_connection('127.0.0.1', port)
                # HELLO
                w.write(encode_envelope(Envelope(op=HELLO, payload={'role': 'worker', 'worker_id': 'w-replay-1'})))
                await w.drain()
                # SUB
                w.write(encode_envelope(Envelope(op=SUB, topic='replay-topic')))
                await w.drain()
                # keep connection open briefly
                await asyncio.sleep(0.2)
                w.close()
                await w.wait_closed()

            wt = asyncio.create_task(worker_sim())

            # wait for worker to register locally and for the OrchestratorClient to persist update
            await asyncio.sleep(0.2)

            # persisted file should exist and contain at least one entry
            assert os.path.exists(fname)
            with open(fname, 'r', encoding='utf-8') as f:
                lines = [l for l in f.readlines() if l.strip()]
            assert len(lines) >= 1

            # now start orchestrator server so Broker.startup can connect and flush

            orchestrator = Orchestrator()
            cleanup_task = asyncio.create_task(orchestrator.cleanup_loop())
            # bind orchestrator to ephemeral port to avoid collisions in CI
            orch_server = await asyncio.start_server(orchestrator.handle, host='127.0.0.1', port=0)
            orch_port = orch_server.sockets[0].getsockname()[1]

            async with orch_server:
                # call broker.startup to initiate connection and flush against ephemeral orchestrator
                msg = {"node_id": "broker-1", "host": "127.0.0.1", "port": port}
                await broker.startup(msg, orchestrator_host='127.0.0.1', orchestrator_port=orch_port)

                # wait for flush/replay to occur (poll for up to 2s)
                deadline = time.time() + 2.0
                found = False
                while time.time() < deadline:
                    await asyncio.sleep(0.1)
                    # persisted file should be empty (or missing) after successful replay
                    remaining = []
                    if os.path.exists(fname):
                        with open(fname, 'r', encoding='utf-8') as f:
                            remaining = [l for l in f.readlines() if l.strip()]

                    if len(remaining) == 0:
                        state = await orchestrator.registry_state()
                        if any(r.get('topic') == 'replay-topic' and r.get('worker_id') == 'w-replay-1' for r in state):
                            found = True
                            break

                assert found, "Orchestrator did not observe replayed worker registration"

            cleanup_task.cancel()
            await wt

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))
