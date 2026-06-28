import msgspec
import asyncio

from .protocol import Envelope


encoder = msgspec.msgpack.Encoder()
decoder = msgspec.msgpack.Decoder(Envelope)


def encode_envelope(envelope: Envelope) -> bytes:
    raw = encoder.encode(envelope)
    size = len(raw).to_bytes(4, "big")
    return size + raw


async def read_envelope(reader: asyncio.StreamReader) -> Envelope:
    size_bytes = await reader.readexactly(4)
    size = int.from_bytes(size_bytes, "big")
    data = await reader.readexactly(size)
    return decoder.decode(data)
