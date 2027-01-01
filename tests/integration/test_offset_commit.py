import struct

import pytest

from group_helpers import expect_sync, expect_waiting, join, join_response, sync
from helpers import (
    broker, expect_bytes, fetch_request, fetch_response, frame, produce_request,
    produce_response,
)


def string(value):
    return struct.pack(">h", len(value)) + value


def commit_request(topics, group=b"analytics", generation=-1, member=b""):
    header = struct.pack(">hhih", 8, 5, 42, -1)
    body = string(group) + struct.pack(">i", generation) + string(member)
    body += struct.pack(">i", len(topics))
    for name, partitions in topics:
        body += string(name) + struct.pack(">i", len(partitions))
        for index, offset, metadata in partitions:
            body += struct.pack(">iq", index, offset)
            body += string(metadata) if metadata is not None else struct.pack(">h", -1)
    return frame(header + body)


def commit_response(topics):
    response = struct.pack(">iii", 42, 0, len(topics))
    for name, partitions in topics:
        response += string(name) + struct.pack(">i", len(partitions))
        for index, error in partitions:
            response += struct.pack(">ih", index, error)
    return frame(response)


def offset_fetch_request(group, topics):
    header = struct.pack(">hhih", 9, 4, 43, -1)
    if topics is None:
        return frame(header + string(group) + struct.pack(">i", -1))
    body = string(group) + struct.pack(">i", len(topics))
    for name, partitions in topics:
        body += string(name) + struct.pack(">i", len(partitions))
        for index in partitions:
            body += struct.pack(">i", index)
    return frame(header + body)


def offset_fetch_response(topics):
    response = struct.pack(">iii", 43, 0, len(topics))
    for name, partitions in topics:
        response += string(name) + struct.pack(">i", len(partitions))
        for index, offset in partitions:
            response += struct.pack(">iqhh", index, offset, 0, 0)
    return frame(response + struct.pack(">h", 0))


def test_commit_reports_each_partition_independently():
    with broker("--topic", "prices", "--topic", "trades") as connect, connect() as client:
        client.sendall(commit_request([
            (b"missing", [(0, 100, None)]),
            (b"prices", [(1, 25, None), (0, 12, b"")]),
            (b"trades", [(0, -1, None)]),
        ]))
        expect_bytes(client, commit_response([
            (b"missing", [(0, 3)]),
            (b"prices", [(1, 3), (0, 0)]),
            (b"trades", [(0, 42)]),
        ]))
        client.sendall(commit_request([(b"prices", [(0, 0, None)])]))
        expect_bytes(client, commit_response([(b"prices", [(0, 0)])]))


@pytest.mark.parametrize("options,metadata,error", [
    ({"group": b""}, None, 24),
    ({"generation": 1}, None, 22),
    ({"member": b"member-1"}, None, 25),
    ({}, b"checkpoint", 42),
])
def test_unsupported_commit_returns_error_without_writing(tmp_path, options, metadata, error):
    with broker("--data-dir", tmp_path, "--topic", "prices") as connect, connect() as client:
        client.sendall(commit_request([(b"prices", [(0, 5, metadata)])], **options))
        expect_bytes(client, commit_response([(b"prices", [(0, error)])]))
    segment = tmp_path / "internal" / "__consumer_offsets-0" / "00000000000000000000.log"
    assert segment.read_bytes() == b""


def test_commit_reports_a_failed_write_and_allows_retry(tmp_path):
    options = ("--data-dir", tmp_path, "--topic", "prices", "--segment-bytes", "1")
    with broker(*options) as connect, connect() as client:
        client.sendall(commit_request([(b"prices", [(0, 7, None)])]))
        expect_bytes(client, commit_response([(b"prices", [(0, 0)])]))

        next_segment = tmp_path / "internal" / "__consumer_offsets-0" / "00000000000000000001.log"
        next_segment.mkdir()
        retry = commit_request([(b"prices", [(0, 8, None)])])
        client.sendall(retry)
        expect_bytes(client, commit_response([(b"prices", [(0, 56)])]))
        client.sendall(offset_fetch_request(b"analytics", [(b"prices", [0])]))
        expect_bytes(client, offset_fetch_response([(b"prices", [(0, 7)])]))
        next_segment.rmdir()
        client.sendall(retry)
        expect_bytes(client, commit_response([(b"prices", [(0, 0)])]))
        client.sendall(offset_fetch_request(b"analytics", [(b"prices", [0])]))
        expect_bytes(client, offset_fetch_response([(b"prices", [(0, 8)])]))


def test_truncated_second_topic_does_not_commit_the_first(tmp_path):
    options = ("--data-dir", tmp_path, "--topic", "prices", "--topic", "trades")
    with broker(*options) as connect, connect() as client:
        request = commit_request([
            (b"prices", [(0, 7, None)]),
            (b"trades", [(0, 8, None)]),
        ])
        client.sendall(frame(request[4:-1]))
        assert client.recv(1) == b""
    segment = tmp_path / "internal" / "__consumer_offsets-0" / "00000000000000000000.log"
    assert segment.read_bytes() == b""


def test_offset_fetch_recovers_each_groups_position_after_crash(tmp_path):
    options = ("--data-dir", tmp_path, "--topic", "prices")
    with broker(*options, kill_on_exit=True) as connect, connect() as client:
        for group, offset in [(b"analytics", 7), (b"dashboard", 2**32 + 1), (b"analytics", 0)]:
            client.sendall(commit_request([(b"prices", [(0, offset, None)])], group=group))
            expect_bytes(client, commit_response([(b"prices", [(0, 0)])]))

    with broker(*options) as connect, connect() as client:
        for group, offset in [(b"analytics", 0), (b"dashboard", 2**32 + 1), (b"new", -1)]:
            client.sendall(offset_fetch_request(group, [(b"prices", [0])]))
            expect_bytes(client, offset_fetch_response([(b"prices", [(0, offset)])]))


def test_offset_fetch_distinguishes_all_commits_from_an_empty_selection():
    with broker("--topic", "prices", "--topic", "trades", "--topic", "news") as connect, connect() as client:
        client.sendall(commit_request([(b"prices", [(0, 0, None)]), (b"trades", [(0, 12, None)])]))
        expect_bytes(client, commit_response([(b"prices", [(0, 0)]), (b"trades", [(0, 0)])]))
        client.sendall(offset_fetch_request(b"analytics", []))
        expect_bytes(client, offset_fetch_response([]))
        client.sendall(offset_fetch_request(b"analytics", None))
        expect_bytes(client, offset_fetch_response([(b"prices", [(0, 0)]), (b"trades", [(0, 12)])]))
        client.sendall(offset_fetch_request(b"new", None))
        expect_bytes(client, offset_fetch_response([]))


def test_offset_fetch_preserves_expired_positions_and_marks_missing_commits():
    options = ("--topic", "prices", "--topic", "trades", "--segment-bytes", "1",
               "--retention-bytes", "1")
    with broker(*options) as connect, connect() as client:
        client.sendall(produce_request(1))
        expect_bytes(client, produce_response(1, 0))
        client.sendall(commit_request([(b"prices", [(0, 1, None)])]))
        expect_bytes(client, commit_response([(b"prices", [(0, 0)])]))
        client.sendall(produce_request(2))
        expect_bytes(client, produce_response(2, 2, start=2))

        topics = [(b"trades", [0]), (b"prices", [0, 1]), (b"unknown", [0])]
        client.sendall(offset_fetch_request(b"analytics", topics))
        expect_bytes(client, offset_fetch_response([
            (b"trades", [(0, -1)]),
            (b"prices", [(0, 1), (1, -1)]),
            (b"unknown", [(0, -1)]),
        ]))
        client.sendall(fetch_request(3, 1))
        expect_bytes(client, fetch_response(3, 4, error=1))


@pytest.mark.parametrize("topics", [
    [(b"prices", [(0, 7, None), (0, 8, None)])],
    [(b"prices", [(0, 7, None)]), (b"prices", [(0, 8, None)])],
])
def test_duplicate_partition_rejects_entire_commit(topics):
    with broker("--topic", "prices") as connect:
        with connect() as client:
            client.sendall(commit_request(topics))
            assert client.recv(1) == b""
        with connect() as client:
            client.sendall(offset_fetch_request(b"analytics", None))
            expect_bytes(client, offset_fetch_response([]))


def test_partition_limit_counts_all_topics_before_committing():
    with broker("--topic", "prices", "--topic", "trades") as connect:
        first = (b"prices", [(0, 7, None)])
        others = [(i, 8, None) for i in range(100)]
        with connect() as client:
            client.sendall(commit_request([first, (b"trades", others)]))
            assert client.recv(1) == b""
        with connect() as client:
            client.sendall(offset_fetch_request(b"analytics", None))
            expect_bytes(client, offset_fetch_response([]))
            client.sendall(commit_request([first, (b"trades", others[:99])]))
            expect_bytes(client, commit_response([
                (b"prices", [(0, 0)]),
                (b"trades", [(0, 0)] + [(i, 3) for i in range(1, 99)]),
            ]))


def test_group_id_limit_in_bytes_across_group_apis():
    with broker("--topic", "prices") as connect, connect() as client:
        group = "é".encode() * 127 + b"x"
        header = struct.pack(">hhih", 10, 2, 41, -1)
        client.sendall(frame(header + string(group) + b"\x00"))
        port = client.getpeername()[1]
        expect_bytes(client, frame(struct.pack(">iihhih9si", 41, 0, 0, -1, 1, 9, b"127.0.0.1", port)))
        topics = [(b"prices", [(0, 7, None)])]
        client.sendall(commit_request(topics, group=group))
        expect_bytes(client, commit_response([(b"prices", [(0, 0)])]))
        client.sendall(offset_fetch_request(group, None))
        expect_bytes(client, offset_fetch_response([(b"prices", [(0, 7)])]))

        too_long = group + b"x"
        client.sendall(frame(header + string(too_long) + b"\x00"))
        expect_bytes(client, frame(struct.pack(">iihhihi", 41, 0, 24, -1, -1, 0, -1)))
        client.sendall(commit_request(topics, group=too_long))
        expect_bytes(client, commit_response([(b"prices", [(0, 24)])]))
        client.sendall(offset_fetch_request(too_long, None))
        expect_bytes(client, frame(struct.pack(">iiih", 43, 0, 0, 24)))


def commit_price(client, member, generation, offset, error=0):
    client.sendall(commit_request([(b"prices", [(0, offset, None)])],
                                  member=member, generation=generation))
    expect_bytes(client, commit_response([(b"prices", [(0, error)])]))


def expect_position(client, offset):
    client.sendall(offset_fetch_request(b"analytics", [(b"prices", [0])]))
    expect_bytes(client, offset_fetch_response([(b"prices", [(0, offset)])]))


def test_only_current_group_members_can_update_a_managed_position(tmp_path):
    options = ("--data-dir", tmp_path, "--topic", "prices")
    with broker(*options, kill_on_exit=True) as connect, connect() as client:
        client.sendall(join())
        member = join_response(client)[4]
        client.sendall(sync(member, 1, [(member, b"prices")]))
        expect_sync(client, b"prices")
        commit_price(client, member, 1, 42)
        commit_price(client, member, 0, 10, error=22)
        commit_price(client, b"unknown", 1, 11, error=25)
        commit_price(client, b"", -1, 12, error=25)
        expect_position(client, 42)

    with broker(*options) as connect, connect() as client:
        commit_price(client, member, 1, 13, error=22)
        expect_position(client, 42)
        commit_price(client, b"", -1, 43)
        expect_position(client, 43)


def test_rebalance_allows_a_final_commit_until_the_generation_changes():
    with broker("--topic", "prices") as connect, connect() as first, connect() as second:
        first.sendall(join())
        leader = join_response(first)[4]
        first.sendall(sync(leader, 1, [(leader, b"prices")]))
        expect_sync(first, b"prices")

        second.sendall(join())
        expect_waiting(second)
        commit_price(first, leader, 1, 42)
        first.sendall(join(leader))
        assert join_response(first)[:2] == (0, 2)
        follower = join_response(second)[4]

        commit_price(first, leader, 1, 10, error=22)
        commit_price(second, follower, 2, 11, error=27)
        expect_position(first, 42)

        first.sendall(sync(leader, 2, [(follower, b"prices")]))
        expect_sync(first)
        second.sendall(sync(follower, 2))
        expect_sync(second, b"prices")
        commit_price(second, follower, 2, 43)
        commit_price(first, leader, 1, 12, error=22)
        expect_position(second, 43)
