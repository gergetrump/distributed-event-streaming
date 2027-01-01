import struct
from io import BytesIO

from helpers import frame


def string(value):
    return struct.pack(">h", len(value)) + value


def join(member=b"", group=b"analytics", protocols=((b"range", b"prices"),),
         session=10000, timeout=30000, kind=b"consumer"):
    request = struct.pack(">hhih", 11, 3, 42, -1) + string(group)
    request += struct.pack(">ii", session, timeout) + string(member) + string(kind)
    request += struct.pack(">i", len(protocols))
    for name, metadata in protocols:
        request += string(name) + frame(metadata)
    return frame(request)


def join_response(client):
    with client.makefile("rb") as stream:
        length, = struct.unpack(">i", stream.read(4))
        assert length > 0
        data = BytesIO(stream.read(length))

    def read(fmt):
        return struct.unpack(fmt, data.read(struct.calcsize(fmt)))

    def text():
        return data.read(read(">h")[0])

    correlation, throttle, error, generation = read(">iihi")
    assert (correlation, throttle) == (42, 0)
    protocol, leader, member = text(), text(), text()
    members = [(text(), data.read(read(">i")[0])) for _ in range(read(">i")[0])]
    assert not data.read()
    return error, generation, protocol, leader, member, members
