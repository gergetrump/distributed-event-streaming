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

        v0 = struct.pack(">ihihhhhhh", 41, 0, 2, 3, 7, 7, 18, 0, 4)
        v3 = struct.pack(">ihBhhhBhhhBiB", 42, 0, 3, 3, 7, 7, 0, 18, 0, 4, 0, 0, 0)
        expect_bytes(client, frame(v0) + frame(v3))


def test_malformed_request_only_disconnects_its_sender():
    with broker() as connect, connect() as healthy, connect() as malformed:
        malformed.sendall(frame(struct.pack(">hhih", 18, 3, 1, -1) + b"\x00\x04x"))
        assert malformed.recv(1) == b""

        healthy.sendall(frame(struct.pack(">hhih", 18, 0, 2, -1)))
        expect_bytes(healthy, frame(struct.pack(">ihihhhhhh", 2, 0, 2, 3, 7, 7, 18, 0, 4)))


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
