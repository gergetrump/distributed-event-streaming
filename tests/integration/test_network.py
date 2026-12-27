"""Loopback tests for the broker transport and Kafka requests."""

import os
import socket
import struct
import subprocess
from contextlib import ExitStack, contextmanager
from pathlib import Path

import pytest


BROKER = os.environ.get("BROKER_EXECUTABLE", Path(__file__).resolve().parents[2] / "build/broker")


@contextmanager
def broker(*options):
    with subprocess.Popen(
        [BROKER, "--port", "0", *options], stdout=subprocess.PIPE, text=True
    ) as process:
        try:
            address = process.stdout.readline().strip()
            port = int(address.split(":")[-1])
            yield lambda: socket.create_connection(("127.0.0.1", port), timeout=3)
            process.terminate()
            assert process.wait(timeout=3) == 0
        finally:
            if process.poll() is None:
                process.kill()


def frame(payload):
    return struct.pack(">i", len(payload)) + payload


def expect_bytes(client, data):
    received = bytearray()
    while len(received) < len(data):
        chunk = client.recv(len(data) - len(received))
        assert chunk, "Disconnected before receiving the full response"
        received.extend(chunk)
    assert received == data


def test_framing():
    with broker("--framed-echo", "--queue-depth", "1") as connect, connect() as a, connect() as b:
        first = frame(b"first")
        second = frame(bytes(range(256)) * 1024)
        a.sendall(first[:2])
        b.sendall(second + first)
        expect_bytes(b, second + first)

        a.sendall(first[2:6])
        b.sendall(first)
        expect_bytes(b, first)
        a.sendall(first[6:])
        a.shutdown(socket.SHUT_WR)
        expect_bytes(a, first)
        assert a.recv(1) == b""


@pytest.mark.parametrize("size", [-1, 0, 33])
def test_invalid_frame_size(size):
    with broker("--framed-echo", "--max-frame-bytes", "32") as connect, connect() as client:
        client.sendall(struct.pack(">i", size))
        assert client.recv(1) == b""


def test_truncated_frame_does_not_break_next_connection():
    with broker("--framed-echo", "--max-frame-bytes", "32") as connect:
        with connect() as client:
            client.sendall(frame(b"truncated")[:-1])
            client.shutdown(socket.SHUT_WR)
            assert client.recv(1) == b""
        with connect() as client:
            valid = frame(b"x" * 32)
            client.sendall(valid)
            expect_bytes(client, valid)


def test_slow_reader():
    with broker("--framed-echo", "--queue-depth", "1", "--max-frame-bytes", "8388608") as connect:
        with connect() as slow, ExitStack() as stack:
            slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            slow.sendall(frame(b"x" * 8388608))
            assert slow.recv(1, socket.MSG_PEEK)

            clients = [stack.enter_context(connect()) for _ in range(8)]
            streams = [b"".join(frame(bytes([i, j]) * 128) for j in range(64)) for i in range(8)]
            for client, stream in zip(clients, streams):
                client.sendall(stream)
            for client, stream in zip(clients, streams):
                expect_bytes(client, stream)


def test_connection_limit():
    with broker("--framed-echo", "--max-connections", "1") as connect, connect() as first:
        data = frame(b"ready")
        first.sendall(data)
        expect_bytes(first, data)
        with connect() as extra:
            assert extra.recv(1) == b""
        first.sendall(data)
        expect_bytes(first, data)


def test_incomplete_frame_times_out():
    with broker("--framed-echo", "--timeout-ms", "200") as connect, connect() as client:
        client.sendall(frame(b"unfinished")[:-1])
        assert client.recv(1) == b""


def test_shutdown():
    with broker("--framed-echo") as connect:
        client = connect()
        data = frame(b"ready")
        client.sendall(data)
        expect_bytes(client, data)
        client.sendall(data[:2])
    with client:
        assert client.recv(1) == b""


def test_raw_echo():
    with broker("--raw-echo") as connect, connect() as client:
        data = b"Hello Broker\n" * 1000
        client.sendall(data)
        expect_bytes(client, data)


def test_api_versions_on_one_connection():
    with broker() as connect, connect() as client:
        classic = struct.pack(">hhih", 18, 0, 41, -1)
        flexible = struct.pack(">hhih", 18, 3, 42, 3) + b"app\x00\x04app\x041.0\x00"
        client.sendall(frame(classic) + frame(flexible))

        v0 = struct.pack(">ihi12h", 41, 0, 4, 0, 7, 7, 1, 4, 4, 3, 7, 7, 18, 0, 4)
        v3 = struct.pack(">ihB", 42, 0, 5)
        for key, low, high in [(0, 7, 7), (1, 4, 4), (3, 7, 7), (18, 0, 4)]:
            v3 += struct.pack(">hhhB", key, low, high, 0)
        v3 += struct.pack(">iB", 0, 0)
        expect_bytes(client, frame(v0) + frame(v3))


def test_malformed_request_only_disconnects_its_sender():
    with broker() as connect, connect() as healthy, connect() as malformed:
        malformed.sendall(frame(struct.pack(">hhih", 18, 3, 1, -1) + b"\x00\x04x"))
        assert malformed.recv(1) == b""

        healthy.sendall(frame(struct.pack(">hhih", 18, 0, 2, -1)))
        expect_bytes(healthy, frame(struct.pack(">ihi12h", 2, 0, 4, 0, 7, 7, 1, 4, 4, 3, 7, 7, 18, 0, 4)))


def test_metadata_advertises_bound_port_and_partition_leader():
    with broker("--topic", "prices") as connect, connect() as client:
        port = client.getpeername()[1]
        request = struct.pack(">hhihi?", 3, 7, 42, -1, -1, False)
        client.sendall(frame(request))

        header = struct.pack(">ii", 42, 0)
        brokers = struct.pack(">iih9sih", 1, 1, 9, b"127.0.0.1", port, -1)
        cluster = struct.pack(">hi", -1, 1)
        topics = struct.pack(">ihh6s?i", 1, 0, 6, b"prices", False, 1)
        partition = struct.pack(">hiiiiiiii", 0, 0, 1, 0, 1, 1, 1, 1, 0)
        expect_bytes(client, frame(header + brokers + cluster + topics + partition))


def test_metadata_does_not_create_unknown_topics():
    with broker() as connect, connect() as client:
        port = client.getpeername()[1]
        header = struct.pack(">hhih", 3, 7, 1, -1)
        client.sendall(frame(header + struct.pack(">ih3s?", 1, 3, b"btc", True)))
        prefix = struct.pack(">iiiih9sihhi", 1, 0, 1, 1, 9, b"127.0.0.1", port, -1, -1, 1)
        expect_bytes(client, frame(prefix + struct.pack(">ihh3s?i", 1, 3, 3, b"btc", False, 0)))

        client.sendall(frame(header + struct.pack(">i?", -1, False)))
        expect_bytes(client, frame(prefix + struct.pack(">i", 0)))


# Two uncompressed price records captured from librdkafka 2.16.0.
PRICES = bytes.fromhex(
    "000000000000000000000051000000000219e44fa600000000000100000193f60f0600"
    "00000193f60f0664ffffffffffffffffffffffffffff000000022400000006425443"
    "0a363530303002027802791800c80102010a363530313000"
)


def produce_topic(topic, batch=PRICES, partition=0):
    name = struct.pack(">h", len(topic)) + topic
    return name + struct.pack(">iii", 1, partition, len(batch)) + batch


def produce_request(correlation, batch=PRICES, acks=1, topic=b"prices", partition=0):
    header = struct.pack(">hhih", 0, 7, correlation, -1)
    body = struct.pack(">hhii", -1, acks, 5000, 1)
    return frame(header + body + produce_topic(topic, batch, partition))


def produce_result(topic, offset, error=0, partition=0):
    name = struct.pack(">h", len(topic)) + topic
    return name + struct.pack(">iihqqq", 1, partition, error, offset, -1, -1 if error else 0)


def produce_response(correlation, offset, error=0, topic=b"prices", partition=0):
    header = struct.pack(">ii", correlation, 1)
    return frame(header + produce_result(topic, offset, error, partition) + bytes(4))


def test_produce_assigns_offsets_across_connections():
    with broker("--topic", "prices") as connect, connect() as a, connect() as b:
        a.sendall(produce_request(10))
        expect_bytes(a, produce_response(10, 0))
        b.sendall(produce_request(11, acks=-1))
        expect_bytes(b, produce_response(11, 2))


def test_produce_without_acks_sends_no_response_frame():
    with broker("--topic", "prices") as connect, connect() as client:
        client.sendall(produce_request(1, acks=0) + produce_request(2))
        expect_bytes(client, produce_response(2, 2))


@pytest.mark.parametrize("options,code", [
    ({"batch": PRICES[:-1] + b"\x01"}, 2),
    ({"topic": b"unknown"}, 3),
    ({"partition": 1}, 3),
    ({"acks": 2}, 21),
    ({"batch": b""}, 42),
    ({"topic": b"bad/topic"}, 17),
    # Compression flag and matching CRC32C.
    ({"batch": PRICES[:17] + bytes.fromhex("0390a9ef0001") + PRICES[23:]}, 76),
])
def test_produce_errors_leave_offset_unchanged(options, code):
    with broker("--topic", "prices") as connect, connect() as client:
        client.sendall(produce_request(1, **options))
        expect_bytes(client, produce_response(1, -1, code, options.get("topic", b"prices"),
                                              options.get("partition", 0)))
        client.sendall(produce_request(2))
        expect_bytes(client, produce_response(2, 0))


def test_malformed_produce_does_not_append():
    with broker("--topic", "prices") as connect:
        with connect() as client:
            client.sendall(frame(produce_request(1)[4:] + b"x"))
            assert client.recv(1) == b""
        with connect() as client:
            client.sendall(produce_request(2))
            expect_bytes(client, produce_response(2, 0))


def fetch_request(correlation, offset, budget=1024, partition=0):
    header = struct.pack(">hhih", 1, 4, correlation, -1)
    body = struct.pack(">iiiiBi", -1, 100, 1, 1024, 0, 1)
    return frame(header + body + struct.pack(">h6siiqi", 6, b"prices", 1, partition, offset, budget))


def fetch_response(correlation, end, records=b"", error=0, partition=0):
    header = struct.pack(">iiih6si", correlation, 0, 1, 6, b"prices", 1)
    result = struct.pack(">ihqqii", partition, error, end, end, -1, len(records))
    return frame(header + result + records)


def test_fetch_replays_whole_batches_with_assigned_offsets():
    with broker("--topic", "prices") as connect, connect() as writer, connect() as reader:
        writer.sendall(produce_request(1) + produce_request(2))
        expect_bytes(writer, produce_response(1, 0) + produce_response(2, 2))

        second = struct.pack(">q", 2) + PRICES[8:]
        reader.sendall(fetch_request(3, 1, budget=1))
        expect_bytes(reader, fetch_response(3, 4, PRICES))
        reader.sendall(fetch_request(4, 2))
        expect_bytes(reader, fetch_response(4, 4, second))
        reader.sendall(fetch_request(5, 0))
        expect_bytes(reader, fetch_response(5, 4, PRICES + second))
        reader.sendall(fetch_request(6, 4))
        expect_bytes(reader, fetch_response(6, 4))


def test_fetch_errors_keep_connection_usable():
    with broker("--topic", "prices") as connect, connect() as client:
        for offset in (-1, 1):
            client.sendall(fetch_request(1, offset))
            expect_bytes(client, fetch_response(1, 0, error=1))
        client.sendall(fetch_request(2, 0, partition=1))
        expect_bytes(client, fetch_response(2, -1, error=3, partition=1))
        client.sendall(fetch_request(3, 0))
        expect_bytes(client, fetch_response(3, 0))


def test_produce_reports_results_per_topic():
    with broker("--topic", "prices", "--topic", "trades") as connect, connect() as client:
        header = struct.pack(">hhihhhii", 0, 7, 42, -1, -1, -1, 5000, 3)
        requests = [produce_topic(name) for name in (b"prices", b"missing", b"trades")]
        client.sendall(frame(header + b"".join(requests)))
        results = [
            produce_result(b"prices", 0),
            produce_result(b"missing", -1, error=3),
            produce_result(b"trades", 0),
        ]
        expect_bytes(client, frame(struct.pack(">ii", 42, 3) + b"".join(results) + bytes(4)))


def test_fetch_never_splits_a_batch_at_the_frame_limit():
    with broker("--topic", "prices", "--max-frame-bytes", "150") as connect, connect() as client:
        client.sendall(produce_request(1) + produce_request(2))
        expect_bytes(client, produce_response(1, 0) + produce_response(2, 2))
        client.sendall(fetch_request(3, 0))
        expect_bytes(client, fetch_response(3, 4, PRICES))


def test_produce_rejects_a_batch_that_cannot_fit_in_a_fetch_reply():
    with broker("--topic", "prices", "--max-frame-bytes", "140") as connect, connect() as client:
        client.sendall(produce_request(1))
        expect_bytes(client, produce_response(1, -1, error=10))
        client.sendall(fetch_request(2, 0))
        expect_bytes(client, fetch_response(2, 0))


def test_rejected_unacknowledged_produce_closes_connection():
    with broker("--topic", "prices") as connect:
        with connect() as writer:
            writer.sendall(produce_request(1, acks=0, batch=b"invalid"))
            assert writer.recv(1) == b""
        with connect() as reader:
            reader.sendall(fetch_request(2, 0))
            expect_bytes(reader, fetch_response(2, 0))


def test_fetch_shares_byte_budget_across_topics():
    with broker("--topic", "prices", "--topic", "trades") as connect, connect() as client:
        for name in (b"prices", b"trades"):
            client.sendall(produce_request(1, topic=name))
            expect_bytes(client, produce_response(1, 0, topic=name))

        header = struct.pack(">hhih", 1, 4, 2, -1)
        body = struct.pack(">iiiiBi", -1, 0, 0, len(PRICES) + 1, 0, 2)
        topics = b"".join(struct.pack(">h6siiqi", 6, name, 1, 0, 0, 1024)
                          for name in (b"prices", b"trades"))
        client.sendall(frame(header + body + topics))

        reply = struct.pack(">iii", 2, 0, 2)
        for name, records in [(b"prices", PRICES), (b"trades", b"")]:
            reply += struct.pack(">h6siihqqii", 6, name, 1, 0, 0, 2, 2, -1, len(records))
            reply += records
        expect_bytes(client, frame(reply))
