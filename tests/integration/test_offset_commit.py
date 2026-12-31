import struct

import pytest

from helpers import broker, expect_bytes, frame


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
        next_segment.rmdir()
        client.sendall(retry)
        expect_bytes(client, commit_response([(b"prices", [(0, 0)])]))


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
