import asyncio
import types

from broker.broker import Broker
from sdk import Client, Worker, subscribe


def test_end_to_end_broker_worker_client():
    async def scenario():
        broker = Broker()
        server = await asyncio.start_server(broker.handle, host="127.0.0.1", port=0)
        port = server.sockets[0].getsockname()[1]

        async with server:
            # Low-level worker simulation to avoid concurrent reader conflicts
            from sdk.transport import encode_envelope, read_envelope
            from sdk.protocol import Envelope

            HELLO = 1
            SUB = 2
            REQ = 3
            REP = 4

            async def worker_sim():
                r, w = await asyncio.open_connection('127.0.0.1', port)
                # HELLO
                w.write(encode_envelope(Envelope(op=HELLO, payload={'role': 'worker', 'worker_id': 'w1'})))
                await w.drain()
                # SUB
                w.write(encode_envelope(Envelope(op=SUB, topic='sum')))
                await w.drain()

                # wait for a single REQ
                req = await read_envelope(r)
                # process and reply
                result = {'result': sum(req.payload.get('values', []))}
                rep = Envelope(op=REP, correlation_id=req.correlation_id, payload=result)
                w.write(encode_envelope(rep))
                await w.drain()

                w.close()
                await w.wait_closed()

            worker_task = asyncio.create_task(worker_sim())

            # allow time for worker to connect and subscribe
            await asyncio.sleep(0.1)

            client = Client()
            await client.connect(host='127.0.0.1', port=port)

            res = await client.request('sum', {'values': [1, 2, 3]}, timeout=2)

            await client.close()

            await worker_task

            return res

    # guard overall scenario to avoid hanging tests
    result = asyncio.run(asyncio.wait_for(scenario(), timeout=5))
    assert result == {"result": 6}
