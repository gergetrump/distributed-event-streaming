import struct
import time

import pytest

from group_helpers import join, join_response, string
from helpers import broker, expect_bytes, frame


def sync(member, generation, assignments=(), group=b"analytics"):
    header = struct.pack(">hhih", 14, 2, 43, -1)
    body = string(group) + struct.pack(">i", generation) + string(member)
    body += struct.pack(">i", len(assignments))
    for target, assignment in assignments:
        body += string(target) + frame(assignment)
    return frame(header + body)


def expect_sync(client, assignment=b"", error=0):
    expect_bytes(client, frame(struct.pack(">iih", 43, 0, error) + frame(assignment)))


def test_leader_retry_returns_original_assignment():
    with broker() as connect, connect() as client:
        client.sendall(join())
        leader = join_response(client)[4]
        client.sendall(sync(leader, 1, [(leader, b"prices\x00")]))
        expect_sync(client, b"prices\x00")
        with connect() as retry:
            retry.sendall(sync(leader, 1, [(leader, b"changed")]))
            expect_sync(retry, b"prices\x00")


def expect_waiting(client):
    client.settimeout(0.05)
    with pytest.raises(TimeoutError):
        client.recv(1)
    client.settimeout(3)


def join_pair(first, second, timeout=30000):
    first.sendall(join(timeout=timeout))
    leader = join_response(first)[4]
    second.sendall(join(timeout=timeout))
    expect_waiting(second)
    first.sendall(join(leader, timeout=timeout))
    assert join_response(first)[:2] == (0, 2)
    result = join_response(second)
    assert result[:2] == (0, 2)
    return leader, result[4]


def test_follower_waits_without_holding_the_only_worker_slot():
    with broker("--queue-depth", "1") as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second)
        second.sendall(sync(follower, 2))
        expect_waiting(second)
        first.sendall(sync(leader, 2, [(follower, b"trades"), (leader, b"prices")]))
        expect_sync(first, b"prices")
        expect_sync(second, b"trades")
        second.sendall(sync(follower, 2))
        expect_sync(second, b"trades")


def test_rebalance_wakes_follower_and_fences_old_leader():
    with broker() as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second)
        second.sendall(sync(follower, 2))
        expect_waiting(second)
        first.sendall(join(leader, protocols=[(b"range", b"new subscription")]))
        second.settimeout(1)
        expect_sync(second, error=27)
        second.sendall(join(follower))
        assert join_response(first)[:2] == (0, 3)
        assert join_response(second)[:2] == (0, 3)
        first.sendall(sync(leader, 2, [(leader, b"stale")]))
        expect_sync(first, error=22)
        first.sendall(sync(leader, 3, [(leader, b"new")]))
        expect_sync(first, b"new")
        second.sendall(sync(follower, 3))
        expect_sync(second)


def test_missing_leader_expires_follower_wait_and_requires_rejoin():
    with broker() as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second, timeout=300)
        second.sendall(sync(follower, 2))
        expect_sync(second, error=27)
        first.sendall(sync(leader, 2))
        expect_sync(first, error=27)
        second.sendall(join(follower))
        assert join_response(second)[:4] == (0, 3, b"range", follower)


def test_leader_cannot_sync_after_deadline_even_without_waiting_followers():
    with broker() as connect, connect() as client:
        client.sendall(join(timeout=100))
        leader = join_response(client)[4]
        time.sleep(0.15)
        client.sendall(sync(leader, 1, [(leader, b"late")]))
        expect_sync(client, error=27)


def test_follower_rejoin_with_same_subscription_keeps_stable_assignment():
    with broker() as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second)
        first.sendall(sync(leader, 2, [(follower, b"prices")]))
        expect_sync(first)
        with connect() as retry:
            retry.settimeout(1)
            retry.sendall(join(follower))
            assert join_response(retry) == (0, 2, b"range", leader, follower, [])
            retry.sendall(sync(follower, 2))
            expect_sync(retry, b"prices")


def test_only_leader_can_publish_valid_assignments():
    with broker() as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second)
        second.sendall(sync(follower, 2, [(leader, b"wrong")]))
        expect_sync(second, error=42)
        first.sendall(sync(leader, 2, [(leader, b"a"), (leader, b"b")]))
        expect_sync(first, error=42)
        first.sendall(sync(leader, 2, [(leader, b"a"), (b"stale", b"b")]))
        expect_sync(first, error=25)
        first.sendall(sync(leader, 2, [(leader, b"prices")]))
        expect_sync(first, b"prices")
        second.sendall(sync(follower, 2, [(follower, b"wrong")]))
        expect_sync(second, error=42)
        second.sendall(sync(follower, 2))
        expect_sync(second)


def test_invalid_requests_cannot_change_assignment():
    with broker() as connect, connect() as client:
        client.sendall(join())
        leader = join_response(client)[4]
        client.sendall(sync(leader, 1, group=b""))
        expect_sync(client, error=24)
        client.sendall(sync(leader, 1, group=b"other"))
        expect_sync(client, error=25)
        client.sendall(sync(b"stranger", 1))
        expect_sync(client, error=25)
        body = sync(leader, 1, [(leader, b"stale")])[4:]
        for malformed in (body[:-1], body + b"x", body[:-9] + struct.pack(">i", -1)):
            with connect() as bad:
                bad.sendall(frame(malformed))
                assert bad.recv(1) == b""
        client.sendall(sync(leader, 1, [(leader, b"valid")]))
        expect_sync(client, b"valid")


def test_rebalance_drops_old_assignments_and_pending_sync_on_shutdown():
    with broker("--queue-depth", "1") as connect, connect() as first, connect() as second:
        leader, follower = join_pair(first, second)
        first.sendall(sync(leader, 2, [(follower, b"old")]))
        expect_sync(first)
        second.sendall(sync(follower, 2))
        expect_sync(second, b"old")
        first.sendall(join(leader))
        expect_waiting(first)
        second.sendall(join(follower))
        assert join_response(first)[:2] == (0, 3)
        assert join_response(second)[:2] == (0, 3)
        second.sendall(sync(follower, 3))
        expect_waiting(second)
