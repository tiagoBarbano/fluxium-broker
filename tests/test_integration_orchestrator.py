import asyncio
import os
import time
import json

from broker.orchestration import Orchestrator
from broker.broker import Broker

from sdk.transport import encode_envelope, read_envelope
from sdk.protocol import Envelope
from broker.constants import HELLO, SUB


def test_orchestrator_registers_brokers_and_workers():
    async def scenario():
        # cleanup any leftover files
        for fn in os.listdir('.'):
            if fn.startswith('.registry_updates_') and fn.endswith('.jsonl'):
                try:
                    os.remove(fn)
                except Exception:
                    pass

        orchestrator = Orchestrator()
        cleanup_task = asyncio.create_task(orchestrator.cleanup_loop())

        orch_server = await asyncio.start_server(orchestrator.handle, host='127.0.0.1', port=0)
        orch_port = orch_server.sockets[0].getsockname()[1]

        async with orch_server:
            # start three brokers
            brokers = []
            servers = []
            for i in range(3):
                b = Broker()
                srv = await asyncio.start_server(b.handle, host='127.0.0.1', port=0)
                port = srv.sockets[0].getsockname()[1]
                # startup with orchestrator address
                await b.startup({"node_id": f"broker-{i+1}", "host": "127.0.0.1", "port": port}, orchestrator_host='127.0.0.1', orchestrator_port=orch_port)
                brokers.append(b)
                servers.append(srv)

            # give brokers time to register with orchestrator
            await asyncio.sleep(0.2)

            # check cluster_state contains 3 brokers
            cluster = await orchestrator.cluster_state()
            ids = {n["node_id"] for n in cluster}
            assert {"broker-1", "broker-2", "broker-3"}.issubset(ids)

            # connect two workers to broker-1 and broker-2
            # worker 1 -> broker-1
            b1_port = servers[0].sockets[0].getsockname()[1]
            r1, w1 = await asyncio.open_connection('127.0.0.1', b1_port)
            w1.write(encode_envelope(Envelope(op=HELLO, payload={'role': 'worker', 'worker_id': 'w-A'})))
            await w1.drain()
            w1.write(encode_envelope(Envelope(op=SUB, topic='topic-A')))
            await w1.drain()

            # worker 2 -> broker-2
            b2_port = servers[1].sockets[0].getsockname()[1]
            r2, w2 = await asyncio.open_connection('127.0.0.1', b2_port)
            w2.write(encode_envelope(Envelope(op=HELLO, payload={'role': 'worker', 'worker_id': 'w-B'})))
            await w2.drain()
            w2.write(encode_envelope(Envelope(op=SUB, topic='topic-B')))
            await w2.drain()

            # allow time for persistence + flush
            await asyncio.sleep(0.5)

            # query orchestrator registry_state and ensure both workers present
            state = await orchestrator.registry_state()
            topics = {(r.get('topic'), r.get('worker_id')) for r in state}
            assert ('topic-A', 'w-A') in topics
            assert ('topic-B', 'w-B') in topics

            # cleanup: close worker sockets and servers
            try:
                w1.close()
                await w1.wait_closed()
            except Exception:
                pass
            try:
                w2.close()
                await w2.wait_closed()
            except Exception:
                pass

            # close orchestrator client connections from brokers so orch_server can shut down cleanly
            for b in brokers:
                try:
                    if getattr(b.cluster, 'writer', None):
                        try:
                            b.cluster.writer.close()
                            await b.cluster.writer.wait_closed()
                        except Exception:
                            pass
                except Exception:
                    pass

            for srv in servers:
                srv.close()
                await srv.wait_closed()

        cleanup_task.cancel()

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))
