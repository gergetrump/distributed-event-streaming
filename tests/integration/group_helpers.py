import struct
from io import BytesIO

import pytest

from helpers import expect_bytes, frame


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


def sync(member, generation, assignments=(), group=b"analytics"):
    header = struct.pack(">hhih", 14, 2, 43, -1)
    body = string(group) + struct.pack(">i", generation) + string(member)
    body += struct.pack(">i", len(assignments))
    for target, assignment in assignments:
        body += string(target) + frame(assignment)
    return frame(header + body)


def expect_sync(client, assignment=b"", error=0):
    expect_bytes(client, frame(struct.pack(">iih", 43, 0, error) + frame(assignment)))


def expect_waiting(client):
    client.settimeout(0.05)
    with pytest.raises(TimeoutError):
        client.recv(1)
    client.settimeout(3)


def join_pair(first, second, timeout=30000, session=10000):
    first.sendall(join(timeout=timeout, session=session))
    leader = join_response(first)[4]
    second.sendall(join(timeout=timeout, session=session))
    expect_waiting(second)
    first.sendall(join(leader, timeout=timeout, session=session))
    assert join_response(first)[:2] == (0, 2)
    result = join_response(second)
    assert result[:2] == (0, 2)
    return leader, result[4]


def heartbeat(member, generation, group=b"analytics"):
    header = struct.pack(">hhih", 12, 2, 44, -1)
    return frame(header + string(group) + struct.pack(">i", generation) + string(member))


def expect_heartbeat(client, error=0):
    expect_bytes(client, frame(struct.pack(">iih", 44, 0, error)))
