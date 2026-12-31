import resource
import socket
import struct
import subprocess

from helpers import BROKER, broker, expect_bytes, frame


def init_request(correlation, transaction=None):
    header = struct.pack(">hhih", 22, 1, correlation, -1)
    key = b"\xff\xff" if transaction is None else struct.pack(">h", len(transaction)) + transaction
    return frame(header + key + struct.pack(">i", 60000))


def init_response(correlation, producer_id, epoch=0, error=0):
    return frame(struct.pack(">iihqh", correlation, 0, error, producer_id, epoch))


def test_ids_are_unique_across_connections_and_repeated_requests():
    with broker() as connect, connect() as first, connect() as second:
        first.sendall(init_request(41))
        expect_bytes(first, init_response(41, 0))
        second.sendall(init_request(42))
        expect_bytes(second, init_response(42, 1))
        first.sendall(init_request(43))
        expect_bytes(first, init_response(43, 2))


def test_restart_skips_unused_ids_even_with_retention(tmp_path):
    options = ("--data-dir", tmp_path, "--retention-bytes", "1", "--segment-bytes", "1")
    with broker(*options, kill_on_exit=True) as connect, connect() as client:
        client.sendall(b"".join(init_request(i) for i in range(1001)))
        expect_bytes(client, b"".join(init_response(i, i) for i in range(1001)))
    with broker(*options) as connect, connect() as client:
        client.sendall(init_request(1))
        expect_bytes(client, init_response(1, 2000))


def test_transactional_requests_do_not_allocate_ids():
    with broker() as connect, connect() as client:
        for transaction in (b"", b"txn"):
            client.sendall(init_request(1, transaction))
            expect_bytes(client, init_response(1, -1, epoch=-1, error=42))
        client.sendall(init_request(2))
        expect_bytes(client, init_response(2, 0))


def test_failed_reservation_can_be_retried_without_issuing_an_id(tmp_path):
    options = [BROKER, "--port", "0", "--data-dir", tmp_path]
    with subprocess.Popen(options, stdout=subprocess.PIPE, text=True) as process:
        try:
            port = int(process.stdout.readline().strip().split(":")[-1])
            with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
                limits = resource.prlimit(process.pid, resource.RLIMIT_FSIZE)
                resource.prlimit(process.pid, resource.RLIMIT_FSIZE, (10, limits[1]))
                client.sendall(init_request(1))
                expect_bytes(client, init_response(1, -1, epoch=-1, error=56))
                resource.prlimit(process.pid, resource.RLIMIT_FSIZE, limits)
                client.sendall(init_request(2))
                expect_bytes(client, init_response(2, 0))
        finally:
            process.terminate()
            process.wait(timeout=3)


def test_interrupted_reservation_preserves_the_previous_block(tmp_path):
    options = ("--data-dir", tmp_path)
    with broker(*options) as connect, connect() as client:
        client.sendall(init_request(1))
        expect_bytes(client, init_response(1, 0))

    segment = tmp_path / "internal" / "producer-ids" / "00000000000000000000.log"
    with segment.open("ab") as log:
        log.write(struct.pack(">q", 1) + b"\x00\x00")
    with broker(*options) as connect, connect() as client:
        client.sendall(init_request(2))
        expect_bytes(client, init_response(2, 1000))
