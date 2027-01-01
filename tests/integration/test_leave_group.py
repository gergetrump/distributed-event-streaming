import struct

from group_helpers import (expect_heartbeat, expect_sync, expect_waiting, heartbeat, join,
                           join_pair, join_response, string, sync)
from helpers import broker, expect_bytes, frame


def leave(member, group=b"analytics"):
    header = struct.pack(">hhih", 13, 2, 45, -1)
    return frame(header + string(group) + string(member))


def expect_leave(client, error=0):
    expect_bytes(client, frame(struct.pack(">iih", 45, 0, error)))


def test_leader_leaves_and_follower_takes_over_without_session_timeout():
    with broker("--queue-depth", "1") as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second)
        first.sendall(sync(leader, 2, [(leader, b"prices")]))
        expect_sync(first, b"prices")
        second.sendall(sync(follower, 2))
        expect_sync(second)

        first.sendall(leave(leader))
        expect_leave(first)
        first.sendall(heartbeat(leader, 2))
        expect_heartbeat(first, error=25)
        second.sendall(heartbeat(follower, 2))
        expect_heartbeat(second, error=27)
        second.sendall(join(follower))
        assert join_response(second) == (0, 3, b"range", follower, follower, [(follower, b"prices")])
        second.sendall(sync(follower, 3, [(follower, b"prices")]))
        expect_sync(second, b"prices")


def test_leaving_member_gets_a_reply_to_its_pending_sync():
    with broker("--queue-depth", "1") as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second)
        second.sendall(sync(follower, 2))
        expect_waiting(second)
        with connect() as other:
            other.sendall(leave(follower))
            expect_leave(other)
        second.settimeout(1)
        expect_sync(second, error=25)
        first.sendall(join(leader))
        assert join_response(first)[:2] == (0, 3)


def test_leaving_member_gets_a_reply_to_its_pending_rejoin():
    with broker("--queue-depth", "1") as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second)
        first.sendall(sync(leader, 2))
        expect_sync(first)
        first.sendall(join(leader))
        expect_waiting(first)
        with connect() as other:
            other.sendall(leave(leader))
            expect_leave(other)
        first.settimeout(1)
        assert join_response(first)[:2] == (25, -1)
        second.sendall(join(follower))
        assert join_response(second)[:4] == (0, 3, b"range", follower)


def test_leave_completes_another_members_pending_join():
    with broker("--queue-depth", "1") as connect, connect() as first, connect() as second:
        first.sendall(join())
        leader = join_response(first)[4]
        second.sendall(join())
        expect_waiting(second)
        first.sendall(leave(leader))
        expect_leave(first)
        error, generation, _, new_leader, member, members = join_response(second)
        assert (error, generation, new_leader) == (0, 2, member)
        assert members == [(member, b"prices")]


def test_leader_leaving_wakes_follower_waiting_for_assignment():
    with broker() as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second)
        second.sendall(sync(follower, 2))
        expect_waiting(second)
        first.sendall(leave(leader))
        expect_leave(first)
        expect_sync(second, error=27)


def test_invalid_leave_cannot_remove_a_member_and_repeat_leave_is_rejected():
    with broker() as connect, connect() as client:
        client.sendall(join())
        member = join_response(client)[4]
        for group, error in [(b"", 24), (b"x" * 256, 24), (b"other", 25)]:
            client.sendall(leave(member, group))
            expect_leave(client, error)
        client.sendall(leave(b"unknown"))
        expect_leave(client, error=25)

        body = leave(member)[4:]
        for malformed in (body[:-1], body + b"x", leave(b"")[4:-2] + b"\xff\xff"):
            with connect() as bad:
                bad.sendall(frame(malformed))
                assert bad.recv(1) == b""

        client.sendall(leave(member))
        expect_leave(client)
        client.sendall(leave(member))
        expect_leave(client, error=25)
        client.sendall(join())
        result = join_response(client)
        assert result[0] == 0 and result[4] != member
