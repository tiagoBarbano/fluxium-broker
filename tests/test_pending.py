import asyncio

from broker.pending import PendingRequests


def test_pending_register_and_resolve():
    pending = PendingRequests()
    loop = asyncio.new_event_loop()
    try:
        fut = loop.create_future()
        pending.register("id1", fut)

        pending.resolve("id1", {"ok": True})

        assert fut.done()
        assert fut.result() == {"ok": True}
    finally:
        loop.close()
