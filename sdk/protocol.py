import msgspec


class Envelope(msgspec.Struct, array_like=True):
    op: int
    topic: str | None = None
    correlation_id: str | None = None
    payload: dict | None = None
    headers: dict | None = None