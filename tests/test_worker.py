import types

from sdk.worker import subscribe, Worker


def test_subscribe_decorator_and_register_handlers():
    # Create a fake module to host handlers
    mod = types.ModuleType("handlers")

    @subscribe("sum")
    async def handle_sum(payload):
        return {"r": sum(payload.get("values", []))}

    # attach to module
    setattr(mod, "handle_sum", handle_sum)

    w = Worker(worker_id="w1")
    w.register_handlers(mod)

    assert "sum" in w._handlers
    assert w._handlers["sum"] is handle_sum
