from broker.registry import ServiceRegistry


def test_register_and_next_worker_round_robin():
    reg = ServiceRegistry()

    class C: pass

    a = C(); b = C(); c = C()

    reg.register("t", a)
    reg.register("t", b)
    reg.register("t", c)

    assert reg.next_worker("t") in (a, b, c)
    # subsequent calls cycle
    first = reg.next_worker("t")
    second = reg.next_worker("t")
    assert second != first

