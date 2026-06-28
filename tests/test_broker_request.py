import asyncio

from broker.broker import Broker
from broker.protocol import Envelope


def test_handle_request_no_worker(monkeypatch):
    broker = Broker()

    sent = []

    async def fake_send(conn, envelope):
        sent.append(envelope)

    monkeypatch.setattr(broker, "send", fake_send)

    class C:
        pass

    conn = C()

    env = Envelope(op=3, topic="nope", correlation_id="c1", payload={})

    asyncio.run(broker.handle_request(conn, env))

    assert sent
    assert sent[0].op == 4
    assert sent[0].payload.get("error") == "no_worker"
