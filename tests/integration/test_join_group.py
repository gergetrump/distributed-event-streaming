import struct
from io import BytesIO

import pytest

from helpers import broker, frame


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


def response(client):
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


def test_first_member_leads_and_retry_keeps_generation_across_connections():
    with broker() as connect, connect() as client:
        client.sendall(join())
        result = response(client)
        member = result[4]
        assert member
        assert result == (0, 1, b"range", member, member, [(member, b"prices")])
        with connect() as retry:
            retry.sendall(join(member))
            assert response(retry) == result


@pytest.mark.parametrize("options,code", [
    ({"group": b""}, 24),
    ({"group": b"x" * 256}, 24),
    ({"session": 0}, 26),
    ({"timeout": -1}, 42),
    ({"member": b"stale"}, 25),
    ({"kind": b"other"}, 23),
    ({"protocols": ()}, 23),
    ({"protocols": [(b"range", b"a"), (b"range", b"b")]}, 42),
])
def test_invalid_join_leaves_group_empty(options, code):
    with broker() as connect, connect() as client:
        client.sendall(join(**options))
        assert response(client) == (code, -1, b"", b"", b"", [])
        client.sendall(join())
        assert response(client)[:2] == (0, 1)


def test_incompatible_member_cannot_change_existing_group():
    with broker() as connect, connect() as client:
        client.sendall(join())
        original = response(client)
        client.sendall(join(protocols=[(b"roundrobin", b"other")]))
        assert response(client)[0] == 23
        client.sendall(join(original[4]))
        assert response(client) == original


def test_join_waits_for_existing_member_without_blocking_worker():
    with broker("--queue-depth", "1") as connect, connect() as first, connect() as second:
        choices = [(b"range", b"a"), (b"roundrobin", b"b")]
        first.sendall(join(protocols=choices))
        leader = response(first)[4]
        second.sendall(join(protocols=[(b"roundrobin", b"c")]))
        second.settimeout(0.1)
        with pytest.raises(TimeoutError):
            second.recv(1)
        second.settimeout(3)
        first.sendall(join(group=b"independent"))
        assert response(first)[:2] == (0, 1)
        first.sendall(join(leader, protocols=choices))
        follower = response(second)
        member = follower[4]
        assert member and member != leader
        assert follower == (0, 2, b"roundrobin", leader, member, [])
        assert response(first) == (0, 2, b"roundrobin", leader, leader,
                                   [(leader, b"b"), (member, b"c")])


def test_rebalance_timeout_removes_members_that_never_rejoin():
    with broker() as connect, connect() as client:
        client.sendall(join(timeout=100))
        missing = response(client)[4]
        client.sendall(join(timeout=100, protocols=[(b"roundrobin", b"a"), (b"range", b"b")]))
        result = response(client)
        current = result[4]
        assert current and current != missing
        assert result == (0, 2, b"roundrobin", current, current, [(current, b"a")])
        client.sendall(join(missing))
        assert response(client)[0] == 25


def test_oversized_leader_reply_does_not_register_member():
    with broker("--max-frame-bytes", "230") as connect, connect() as client:
        client.sendall(join(protocols=[(b"range", bytes(100))]))
        assert response(client)[0] == 10
        client.sendall(join())
        assert response(client)[:2] == (0, 1)


def test_malformed_join_is_rejected_before_registration():
    with broker() as connect:
        for body in (join()[4:-1], join()[4:] + b"x"):
            with connect() as client:
                client.sendall(frame(body))
                assert client.recv(1) == b""
        with connect() as client:
            client.sendall(join())
            assert response(client)[:2] == (0, 1)


def test_shutdown_cancels_pending_join():
    with broker() as connect, connect() as client:
        client.sendall(join())
        response(client)
        client.sendall(join())
        client.settimeout(0.1)
        with pytest.raises(TimeoutError):
            client.recv(1)


def test_group_limit_rejects_new_groups_but_allows_rejoining():
    with broker() as connect, connect() as client:
        for index in range(100):
            client.sendall(join(group=str(index).encode()))
            result = response(client)
            assert result[0] == 0
        client.sendall(join(group=b"extra"))
        assert response(client)[0] == 15
        client.sendall(join(result[4], group=b"99"))
        assert response(client) == result


def test_exact_leader_response_limit_allows_join():
    # 24 fixed bytes, three 32-byte IDs, a five-byte name, six member field bytes and 100 metadata bytes.
    with broker("--max-frame-bytes", "231") as connect, connect() as client:
        client.sendall(join(protocols=[(b"range", bytes(100))]))
        assert response(client)[:2] == (0, 1)
