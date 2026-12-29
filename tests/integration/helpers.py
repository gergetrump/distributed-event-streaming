import os
import signal
import socket
import struct
import subprocess
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory


DEFAULT_BROKER = Path(__file__).resolve().parents[2] / "build/broker"
BROKER = Path(os.environ.get("BROKER_EXECUTABLE", DEFAULT_BROKER)).resolve()


@contextmanager
def broker(*options, kill_on_exit=False):
    with TemporaryDirectory() as workdir, subprocess.Popen(
        [BROKER, "--port", "0", *options], cwd=workdir, stdout=subprocess.PIPE, text=True
    ) as process:
        try:
            address = process.stdout.readline().strip()
            port = int(address.split(":")[-1])
            yield lambda: socket.create_connection(("127.0.0.1", port), timeout=3)
            if kill_on_exit:
                process.kill()
                assert process.wait(timeout=3) == -signal.SIGKILL
            else:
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


def produce_result(topic, offset, error=0, partition=0, start=0):
    name = struct.pack(">h", len(topic)) + topic
    return name + struct.pack(">iihqqq", 1, partition, error, offset, -1, -1 if error else start)


def produce_response(correlation, offset, error=0, topic=b"prices", partition=0, start=0):
    header = struct.pack(">ii", correlation, 1)
    return frame(header + produce_result(topic, offset, error, partition, start) + bytes(4))


def fetch_request(correlation, offset, budget=1024, partition=0):
    header = struct.pack(">hhih", 1, 4, correlation, -1)
    body = struct.pack(">iiiiBi", -1, 100, 1, 1024, 0, 1)
    return frame(header + body + struct.pack(">h6siiqi", 6, b"prices", 1, partition, offset, budget))


def fetch_response(correlation, end, records=b"", error=0, partition=0):
    header = struct.pack(">iiih6si", correlation, 0, 1, 6, b"prices", 1)
    result = struct.pack(">ihqqii", partition, error, end, end, -1, len(records))
    return frame(header + result + records)
