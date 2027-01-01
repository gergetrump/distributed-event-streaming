import struct
import time

from group_helpers import expect_sync, expect_waiting, join, join_pair, join_response, string, sync
from helpers import broker, expect_bytes, frame


def heartbeat(member, generation, group=b"analytics"):
    header = struct.pack(">hhih", 12, 2, 44, -1)
    return frame(header + string(group) + struct.pack(">i", generation) + string(member))


def expect_heartbeat(client, error=0):
    expect_bytes(client, frame(struct.pack(">iih", 44, 0, error)))


def test_heartbeat_before_and_after_sync_and_during_rebalance():
    with broker("--queue-depth", "1") as connect, connect() as first, connect() as second:
        first.sendall(join())
        member = join_response(first)[4]
        first.sendall(heartbeat(member, 1))
        expect_heartbeat(first)
        first.sendall(sync(member, 1, [(member, b"prices")]))
        expect_sync(first, b"prices")
        first.sendall(heartbeat(member, 1))
        expect_heartbeat(first)
        second.sendall(join())
        expect_waiting(second)
        first.sendall(heartbeat(member, 1))
        expect_heartbeat(first, error=27)
        first.sendall(join(member))
        assert join_response(first)[:2] == (0, 2)
        assert join_response(second)[:2] == (0, 2)


def test_only_current_heartbeats_keep_a_session_alive():
    with broker() as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second, session=6000)
        first.sendall(sync(leader, 2, [(leader, b"prices")]))
        expect_sync(first, b"prices")
        second.sendall(sync(follower, 2))
        expect_sync(second)

        time.sleep(3)
        first.sendall(heartbeat(leader, 1))
        expect_heartbeat(first, error=22)
        second.sendall(heartbeat(follower, 2))
        expect_heartbeat(second)

        time.sleep(3.3)
        first.sendall(heartbeat(leader, 2))
        expect_heartbeat(first, error=25)
        second.sendall(heartbeat(follower, 2))
        expect_heartbeat(second, error=27)
        second.sendall(join(follower))
        assert join_response(second) == (0, 3, b"range", follower, follower, [(follower, b"prices")])
        second.sendall(sync(follower, 3, [(follower, b"prices")]))
        expect_sync(second, b"prices")


def test_idle_groups_release_capacity_without_another_request_to_them():
    with broker() as connect, connect() as client:
        for i in range(100):
            client.sendall(join(group=str(i).encode(), timeout=100))
            assert join_response(client)[0] == 0

        # No leader sends SyncGroup, then nobody rejoins.
        time.sleep(0.5)
        client.sendall(join(group=b"new"))
        assert join_response(client)[:2] == (0, 1)


def test_invalid_heartbeats_do_not_change_membership():
    with broker() as connect, connect() as client:
        client.sendall(join())
        member = join_response(client)[4]
        for group, error in [(b"", 24), (b"x" * 256, 24), (b"other", 25)]:
            client.sendall(heartbeat(member, 1, group))
            expect_heartbeat(client, error)
        client.sendall(heartbeat(b"unknown", 1))
        expect_heartbeat(client, error=25)

        body = heartbeat(member, 1)[4:]
        for malformed in (body[:-1], body + b"x", heartbeat(b"", 1)[4:-2] + b"\xff\xff"):
            with connect() as bad:
                bad.sendall(frame(malformed))
                assert bad.recv(1) == b""
        client.sendall(heartbeat(member, 1))
        expect_heartbeat(client)
