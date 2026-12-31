import resource
import signal
import socket
import struct
import subprocess

import pytest

from helpers import (
    BROKER, PRICES, broker, expect_bytes, fetch_request, fetch_response, frame,
    produce_request, produce_response, sequenced_prices, start_producer,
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


@pytest.mark.parametrize("sequenced, restart, roll", [
    pytest.param(False, False, False, id="ordinary"),
    pytest.param(True, False, False, id="idempotent"),
    pytest.param(True, True, False, id="restart"),
    pytest.param(True, True, True, id="restart-after-roll"),
])
def test_failed_partial_append_preserves_previous_batch_and_offset(tmp_path, sequenced, restart, roll):
    first = sequenced_prices(0) if sequenced else PRICES
    second = sequenced_prices(2) if sequenced else PRICES
    options = ["--topic", "prices", "--data-dir", tmp_path]
    if roll:
        options.extend(["--segment-bytes", str(len(first))])

    def retry(client):
        client.sendall(fetch_request(3, 0))
        expect_bytes(client, fetch_response(3, 2, first))
        client.sendall(produce_request(4, second))
        expect_bytes(client, produce_response(4, 2))
        client.sendall(fetch_request(5, 0))
        expected = first + struct.pack(">q", 2) + second[8:]
        expect_bytes(client, fetch_response(5, 4, expected))

    with subprocess.Popen([BROKER, "--port", "0", *options], stdout=subprocess.PIPE,
                          text=True) as process:
        try:
            port = int(process.stdout.readline().strip().split(":")[-1])
            with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
                if sequenced:
                    start_producer(client)
                client.sendall(produce_request(1, first))
                expect_bytes(client, produce_response(1, 0))

                # Allow only the first ten bytes of the second batch to reach the file.
                cap = 10 if roll else len(first) + 10
                limits = resource.prlimit(process.pid, resource.RLIMIT_FSIZE)
                resource.prlimit(process.pid, resource.RLIMIT_FSIZE, (cap, limits[1]))
                client.sendall(produce_request(2, second))
                expect_bytes(client, produce_response(2, -1, error=56))
                resource.prlimit(process.pid, resource.RLIMIT_FSIZE, limits)
                if restart:
                    client.sendall(fetch_request(3, 0))
                    expect_bytes(client, fetch_response(3, 2, first))
                    process.kill()
                    assert process.wait(timeout=3) == -signal.SIGKILL
                else:
                    retry(client)
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=3)

    if restart:
        with broker(*options) as connect, connect() as client:
            retry(client)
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
    assert start_once(tmp_path, "--max-frame-bytes", "146").returncode == 1
    with broker("--data-dir", tmp_path, "--max-frame-bytes", "147") as connect, connect() as client:
        client.sendall(fetch_request(1, 0))
        expect_bytes(client, fetch_response(1, 2, PRICES))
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


def test_incomplete_older_segment_stops_startup_without_repair(tmp_path):
    directory = tmp_path / "prices-0"
    directory.mkdir()
    first = directory / "00000000000000000000.log"
    last = directory / "00000000000000000002.log"
    first.write_bytes(PRICES + SECOND[:10])
    last.write_bytes(SECOND)

    result = start_once(tmp_path)
    assert result.returncode == 1
    assert str(first) in result.stderr
    assert first.read_bytes() == PRICES + SECOND[:10]
    assert last.read_bytes() == SECOND


def test_roll_and_recover_across_segments(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path, "--segment-bytes", "100")
    with broker(*options, kill_on_exit=True) as connect, connect() as client:
        client.sendall(produce_request(1) + produce_request(2))
        expect_bytes(client, produce_response(1, 0) + produce_response(2, 2))

    directory = tmp_path / "prices-0"
    assert (directory / "00000000000000000000.log").read_bytes() == PRICES
    assert (directory / "00000000000000000002.log").read_bytes() == SECOND
    last = directory / "00000000000000000004.log"
    last.write_bytes(THIRD[:-5])

    with broker(*options) as connect, connect() as client:
        assert last.read_bytes() == b""
        client.sendall(fetch_request(8, 0))
        expect_bytes(client, fetch_response(8, 4, PRICES + SECOND))
        client.sendall(produce_request(3))
        expect_bytes(client, produce_response(3, 4))
        client.sendall(fetch_request(4, 1))
        expect_bytes(client, fetch_response(4, 6, PRICES + SECOND + THIRD))
        client.sendall(fetch_request(5, 2, budget=100))
        expect_bytes(client, fetch_response(5, 6, SECOND))
    assert last.read_bytes() == THIRD


def test_many_segments_with_a_low_open_file_limit(tmp_path):
    options = ["--topic", "prices", "--data-dir", tmp_path, "--port", "0", "--segment-bytes", "100"]
    with subprocess.Popen([BROKER, *options], stdout=subprocess.PIPE, text=True) as process:
        try:
            port = int(process.stdout.readline().strip().split(":")[-1])
            resource.prlimit(process.pid, resource.RLIMIT_NOFILE, (32, 32))
            with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
                for i in range(40):
                    client.sendall(produce_request(i))
                    expect_bytes(client, produce_response(i, i * 2))
                client.sendall(fetch_request(41, 0, budget=100))
                expect_bytes(client, fetch_response(41, 80, PRICES))
        finally:
            process.terminate()
            process.wait(timeout=3)


@pytest.mark.parametrize("name", [
    "00000000000000000001.log",
    "00000000000000000004.log",
    "invalid.log",
])
def test_unexpected_segment_stops_startup_without_repair(tmp_path, name):
    directory = tmp_path / "prices-0"
    directory.mkdir()
    first = directory / "00000000000000000000.log"
    other = directory / name
    first.write_bytes(PRICES)
    other.write_bytes(b"\x00")

    result = start_once(tmp_path)
    assert result.returncode == 1
    assert str(other) in result.stderr
    assert first.read_bytes() == PRICES
    assert other.read_bytes() == b"\x00"


def test_failed_roll_preserves_offset_and_existing_files(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path, "--segment-bytes", "100")
    with broker(*options) as connect, connect() as client:
        client.sendall(produce_request(1))
        expect_bytes(client, produce_response(1, 0))

        next_file = tmp_path / "prices-0" / "00000000000000000002.log"
        next_file.write_bytes(b"occupied")
        client.sendall(produce_request(2))
        expect_bytes(client, produce_response(2, -1, error=56))
        assert next_file.read_bytes() == b"occupied"
        next_file.unlink()

        client.sendall(produce_request(3))
        expect_bytes(client, produce_response(3, 2))
        client.sendall(fetch_request(4, 0))
        expect_bytes(client, fetch_response(4, 4, PRICES + SECOND))


def test_sparse_index_rebuild_after_interrupted_append(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path, "--index-interval-bytes", "186")
    with broker(*options, kill_on_exit=True) as connect, connect() as client:
        for i in range(5):
            client.sendall(produce_request(i))
            expect_bytes(client, produce_response(i, 2 * i))

    segment = tmp_path / "prices-0" / "00000000000000000000.log"
    with segment.open("ab") as file:
        file.write(struct.pack(">q", 10) + PRICES[8:-1])

    with broker(*options) as connect, connect() as client:
        client.sendall(fetch_request(5, 3, budget=186))
        expect_bytes(client, fetch_response(5, 10, SECOND + THIRD))
        client.sendall(produce_request(6))
        expect_bytes(client, produce_response(6, 10))
        client.sendall(fetch_request(7, 11))
        expect_bytes(client, fetch_response(7, 12, struct.pack(">q", 10) + PRICES[8:]))


def test_retention_expires_offsets_independently_per_partition(tmp_path):
    options = ("--topic", "prices", "--topic", "trades", "--data-dir", tmp_path,
               "--segment-bytes", "100", "--retention-bytes", "186")
    with broker(*options, kill_on_exit=True) as connect, connect() as writer, connect() as reader:
        writer.sendall(produce_request(1, topic=b"trades"))
        expect_bytes(writer, produce_response(1, 0, topic=b"trades"))
        writer.sendall(produce_request(2) + produce_request(3))
        expect_bytes(writer, produce_response(2, 0) + produce_response(3, 2))
        reader.sendall(fetch_request(4, 0))
        expect_bytes(reader, fetch_response(4, 4, PRICES + SECOND))

        writer.sendall(produce_request(5))
        expect_bytes(writer, produce_response(5, 4, start=2))
        reader.sendall(fetch_request(6, 1) + fetch_request(7, 2))
        expect_bytes(reader, fetch_response(6, 6, error=1) + fetch_response(7, 6, SECOND + THIRD))

    assert (tmp_path / "trades-0" / "00000000000000000000.log").read_bytes() == PRICES
    with broker(*options) as connect, connect() as client:
        client.sendall(fetch_request(8, 0) + fetch_request(9, 6))
        expect_bytes(client, fetch_response(8, 6, error=1) + fetch_response(9, 6))
        client.sendall(produce_request(10))
        expect_bytes(client, produce_response(10, 6, start=4))


def test_failed_cleanup_retries_without_failing_the_append(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path, "--segment-bytes", "100",
               "--retention-bytes", "100")
    with broker(*options) as connect, connect() as client:
        client.sendall(produce_request(1))
        expect_bytes(client, produce_response(1, 0))

        # A directory at the old path makes unlink fail even when tests run as root.
        first = tmp_path / "prices-0" / "00000000000000000000.log"
        saved = first.rename(first.with_suffix(".saved"))
        first.mkdir()
        client.sendall(produce_request(2))
        expect_bytes(client, produce_response(2, 2, start=0))
        first.rmdir()
        saved.rename(first)
        client.sendall(fetch_request(3, 0))
        expect_bytes(client, fetch_response(3, 4, PRICES + SECOND))

        client.sendall(produce_request(4))
        expect_bytes(client, produce_response(4, 4, start=4))
        assert not first.exists()


def test_retention_checks_the_entire_partition_before_deleting(tmp_path):
    directory = tmp_path / "prices-0"
    directory.mkdir()
    segments = {
        directory / "00000000000000000002.log": SECOND,
        directory / "00000000000000000004.log": THIRD,
        directory / "00000000000000000006.log": struct.pack(">q", 6) + PRICES[8:-1] + b"\x01",
    }
    for path, data in segments.items():
        path.write_bytes(data)

    result = start_once(tmp_path, "--retention-bytes", "1")
    assert result.returncode == 1
    assert "checksum" in result.stderr
    for path, data in segments.items():
        assert path.read_bytes() == data


@pytest.mark.parametrize("value", ["0", "-1", "3GB", "18446744073709551616"])
def test_invalid_retention_limit_does_not_open_the_log(tmp_path, value):
    assert start_once(tmp_path, "--retention-bytes", value).returncode == 1
    assert not (tmp_path / "prices-0").exists()


def test_retention_accepts_limits_over_four_gibibytes(tmp_path):
    assert start_once(tmp_path, "--retention-bytes", str(5 * 1024**3)).returncode == 0


def test_list_offsets_tracks_retention_and_restart(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path,
               "--segment-bytes", str(len(PRICES)), "--retention-bytes", str(len(PRICES)))

    def check_offsets(client, earliest, latest):
        for correlation, selector, offset in [(3, -2, earliest), (4, -1, latest)]:
            header = struct.pack(">hhih", 2, 2, correlation, -1)
            body = struct.pack(">iBih6siiq", -1, 0, 1, 6, b"prices", 1, 0, selector)
            client.sendall(frame(header + body))
            response = struct.pack(">iiih6siihqq", correlation, 0, 1, 6, b"prices", 1, 0, 0, -1, offset)
            expect_bytes(client, frame(response))

    with broker(*options) as connect, connect() as client:
        check_offsets(client, 0, 0)
        client.sendall(produce_request(1) + produce_request(2))
        expect_bytes(client, produce_response(1, 0) + produce_response(2, 2, start=2))
        check_offsets(client, 2, 4)

    with broker(*options) as connect, connect() as client:
        check_offsets(client, 2, 4)
        client.sendall(fetch_request(5, 2) + fetch_request(6, 4))
        expect_bytes(client, fetch_response(5, 4, SECOND) + fetch_response(6, 4))


def test_broker_reserves_consumer_offsets_for_internal_use(tmp_path):
    result = start_once(tmp_path, "--topic", "__consumer_offsets")
    assert result.returncode == 1
    assert "__consumer_offsets" in result.stderr
    assert not (tmp_path / "__consumer_offsets-0").exists()


def test_broker_recovers_internal_offsets_before_listening(tmp_path):
    directory = tmp_path / "internal" / "__consumer_offsets-0"
    directory.mkdir(parents=True)
    segment = directory / "00000000000000000000.log"
    segment.write_bytes(bytes(5))
    assert start_once(tmp_path).returncode == 0
    assert segment.read_bytes() == b""

    # A valid price batch is not an offset commit.
    segment.write_bytes(PRICES)
    assert start_once(tmp_path).returncode == 1
    assert segment.read_bytes() == PRICES


def test_corrupt_producer_snapshot_blocks_startup_before_retention(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path, "--segment-bytes", "1",
               "--retention-bytes", "1")
    with broker(*options) as connect, connect() as client:
        start_producer(client)
        client.sendall(produce_request(2, sequenced_prices(0)))
        expect_bytes(client, produce_response(2, 0))
        client.sendall(produce_request(3))
        expect_bytes(client, produce_response(3, 2, start=2))
    directory = tmp_path / "prices-0"
    snapshot = directory / "producer.snapshot"
    damaged = bytearray(snapshot.read_bytes())
    damaged[-2] ^= 1
    snapshot.write_bytes(damaged)
    (directory / "00000000000000000004.log").write_bytes(THIRD)
    assert start_once(tmp_path, "--retention-bytes", "1").returncode == 1
    assert (directory / "00000000000000000002.log").read_bytes() == SECOND


def test_snapshot_without_segments_cannot_restart_offsets_at_zero(tmp_path):
    directory = tmp_path / "prices-0"
    directory.mkdir()
    (directory / "producer.snapshot").write_bytes(b"orphaned")
    assert start_once(tmp_path).returncode == 1
    assert not list(directory.glob("*.log"))


@pytest.mark.parametrize("snapshot_only", [False, True])
def test_restart_rejects_unreserved_producer_id(tmp_path, snapshot_only):
    with broker("--data-dir", tmp_path, "--topic", "prices", "--segment-bytes", "100",
                "--retention-bytes", "100") as connect, connect() as client:
        start_producer(client)
        client.sendall(produce_request(2, sequenced_prices(0)))
        expect_bytes(client, produce_response(2, 0))
        if snapshot_only:
            client.sendall(produce_request(3))
            expect_bytes(client, produce_response(3, 2, start=2))

    journal = tmp_path / "internal" / "producer-ids" / "00000000000000000000.log"
    journal.unlink()
    result = start_once(tmp_path)
    assert result.returncode == 1
    assert "producer ID" in result.stderr
