import resource
import socket
import struct
import subprocess

import pytest

from helpers import (
    BROKER, PRICES, broker, expect_bytes, fetch_request, fetch_response,
    produce_request, produce_response,
)

SECOND = struct.pack(">q", 2) + PRICES[8:]
THIRD = struct.pack(">q", 4) + PRICES[8:]


def test_replay_and_continue_after_restart(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path, "--topic", "trades")
    with broker(*options) as connect, connect() as client:
        client.sendall(produce_request(1) + produce_request(2))
        expect_bytes(client, produce_response(1, 0) + produce_response(2, 2))
        client.sendall(produce_request(3, topic=b"trades"))
        expect_bytes(client, produce_response(3, 0, topic=b"trades"))

    assert (tmp_path / "prices-0" / "00000000000000000000.log").read_bytes() == PRICES + SECOND
    assert (tmp_path / "trades-0" / "00000000000000000000.log").read_bytes() == PRICES

    with broker(*options) as connect, connect() as client:
        for offset in (0, 1, 0):
            client.sendall(fetch_request(4, offset))
            expect_bytes(client, fetch_response(4, 4, PRICES + SECOND))
        client.sendall(produce_request(5) + produce_request(6, topic=b"trades"))
        expect_bytes(client, produce_response(5, 4) + produce_response(6, 2, topic=b"trades"))


def start_once(directory, *options):
    return subprocess.run(
        [BROKER, "--port", "0", "--smoke-test", "--topic", "prices", "--data-dir", directory, *options],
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


def test_replay_and_continue_after_crash_with_partial_tail(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path)
    with broker(*options, kill_on_exit=True) as connect, connect() as client:
        client.sendall(produce_request(1) + produce_request(2))
        expect_bytes(client, produce_response(1, 0) + produce_response(2, 2))

    # Simulate an interrupted third write without racing the broker.
    with (tmp_path / "prices-0" / "00000000000000000000.log").open("ab") as segment:
        segment.write(THIRD[:-5])

    with broker(*options) as connect, connect() as client:
        client.sendall(fetch_request(3, 0))
        expect_bytes(client, fetch_response(3, 4, PRICES + SECOND))
        client.sendall(produce_request(4))
        expect_bytes(client, produce_response(4, 4))

    with broker(*options) as connect, connect() as client:
        client.sendall(fetch_request(5, 0))
        expect_bytes(client, fetch_response(5, 6, PRICES + SECOND + THIRD))


@pytest.mark.parametrize("cut", [1, len(PRICES) - 1], ids=["short-header", "short-records"])
def test_incomplete_first_batch_is_removed_on_restart(tmp_path, cut):
    segment = tmp_path / "prices-0" / "00000000000000000000.log"
    segment.parent.mkdir()
    segment.write_bytes(PRICES[:cut])

    assert start_once(tmp_path).returncode == 0
    assert segment.read_bytes() == b""


def test_lower_frame_limit_does_not_truncate_existing_batch(tmp_path):
    segment = tmp_path / "prices-0" / "00000000000000000000.log"
    segment.parent.mkdir()
    segment.write_bytes(PRICES)

    assert start_once(tmp_path, "--max-frame-bytes", "80").returncode == 1
    assert segment.read_bytes() == PRICES


@pytest.mark.parametrize("tail", [
    pytest.param(b"\xff", id="invalid-partial-offset"),
    pytest.param(SECOND[:12] + b"\x01", id="invalid-partial-epoch"),
    pytest.param(SECOND[:16] + b"\x01", id="bad-magic"),
    pytest.param(SECOND[:-1] + b"\x01", id="bad-crc"),
    pytest.param(SECOND[:-1] + b"\x01\x00", id="bad-crc-before-partial-tail"),
    pytest.param(struct.pack(">q", 3) + PRICES[8:], id="offset-gap"),
    pytest.param(struct.pack(">qi", 2, -1), id="negative-length"),
    pytest.param(struct.pack(">qi", 2, 55), id="too-short"),
    pytest.param(struct.pack(">qi", 2, 0x7fffffff) + PRICES[12:], id="oversized"),
    pytest.param(struct.pack(">qi", 2, len(PRICES) - 11) + PRICES[12:], id="inflated-length"),
    pytest.param(struct.pack(">qi", 2, 500) + PRICES[12:] + THIRD, id="corrupt-middle-length"),
    pytest.param(struct.pack(">qi", 2, 500) + PRICES[12:-1], id="inconsistent-last-record"),
    pytest.param(struct.pack(">qi", 2, 56) + PRICES[12:61], id="impossible-record-count"),
    pytest.param(SECOND[:62] + b"\x01" + SECOND[63:-1], id="bad-record-before-cut"),
    pytest.param(SECOND[:61] + b"\x34", id="no-room-for-second-record"),
])
def test_invalid_segment_stops_startup_without_changing_file(tmp_path, tail):
    assert start_once(tmp_path).returncode == 0
    segment = tmp_path / "prices-0" / "00000000000000000000.log"
    assert segment.read_bytes() == b""
    segment.write_bytes(PRICES + tail)

    result = start_once(tmp_path)
    assert result.returncode == 1
    assert str(segment) in result.stderr
    assert segment.read_bytes() == PRICES + tail
