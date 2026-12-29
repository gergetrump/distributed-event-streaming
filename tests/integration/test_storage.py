import resource
import socket
import struct
import subprocess

import pytest

from helpers import (
    BROKER, PRICES, broker, expect_bytes, fetch_request, fetch_response,
    produce_request, produce_response,
)


def test_replay_and_continue_after_restart(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path, "--topic", "trades")
    with broker(*options) as connect, connect() as client:
        client.sendall(produce_request(1) + produce_request(2))
        expect_bytes(client, produce_response(1, 0) + produce_response(2, 2))
        client.sendall(produce_request(3, topic=b"trades"))
        expect_bytes(client, produce_response(3, 0, topic=b"trades"))

    second = struct.pack(">q", 2) + PRICES[8:]
    assert (tmp_path / "prices-0" / "00000000000000000000.log").read_bytes() == PRICES + second
    assert (tmp_path / "trades-0" / "00000000000000000000.log").read_bytes() == PRICES

    with broker(*options) as connect, connect() as client:
        for offset in (0, 1, 0):
            client.sendall(fetch_request(4, offset))
            expect_bytes(client, fetch_response(4, 4, PRICES + second))
        client.sendall(produce_request(5) + produce_request(6, topic=b"trades"))
        expect_bytes(client, produce_response(5, 4) + produce_response(6, 2, topic=b"trades"))


def start_once(directory):
    return subprocess.run(
        [BROKER, "--port", "0", "--smoke-test", "--topic", "prices", "--data-dir", directory],
        capture_output=True, text=True, timeout=5,
    )


def test_only_one_broker_can_append_to_a_segment(tmp_path):
    with broker("--data-dir", tmp_path, "--topic", "prices"):
        assert start_once(tmp_path).returncode != 0
    assert start_once(tmp_path).returncode == 0


def test_failed_partial_append_preserves_previous_batch_and_offset(tmp_path):
    options = ["--topic", "prices", "--data-dir", tmp_path, "--port", "0"]
    with subprocess.Popen([BROKER, *options], stdout=subprocess.PIPE, text=True) as process:
        try:
            port = int(process.stdout.readline().strip().split(":")[-1])
            with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
                client.sendall(produce_request(1))
                expect_bytes(client, produce_response(1, 0))

                cap = len(PRICES) + 10
                limits = resource.prlimit(process.pid, resource.RLIMIT_FSIZE)
                resource.prlimit(process.pid, resource.RLIMIT_FSIZE, (cap, limits[1]))
                client.sendall(produce_request(2))
                expect_bytes(client, produce_response(2, -1, error=56))
                resource.prlimit(process.pid, resource.RLIMIT_FSIZE, limits)
                client.sendall(produce_request(3))
                expect_bytes(client, produce_response(3, 2))
        finally:
            process.terminate()
            process.wait(timeout=3)
    assert start_once(tmp_path).returncode == 0


@pytest.mark.parametrize("tail", [
    b"\x00",
    struct.pack(">q", 2) + PRICES[8:-1],
    struct.pack(">q", 2) + PRICES[8:-1] + b"\x01",
    struct.pack(">q", 3) + PRICES[8:],
    struct.pack(">qi", 2, 0x7fffffff) + PRICES[12:],
], ids=["short-header", "short-records", "bad-crc", "offset-gap", "bad-length"])
def test_invalid_segment_stops_startup_without_changing_file(tmp_path, tail):
    assert start_once(tmp_path).returncode == 0
    segment = tmp_path / "prices-0" / "00000000000000000000.log"
    assert segment.read_bytes() == b""
    segment.write_bytes(PRICES + tail)

    result = start_once(tmp_path)
    assert result.returncode == 1
    assert str(segment) in result.stderr
    assert segment.read_bytes() == PRICES + tail
