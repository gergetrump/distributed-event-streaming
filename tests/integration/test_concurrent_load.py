import socket
import struct
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

from confluent_kafka import Consumer, Producer, TopicPartition

from helpers import (
    broker, expect_bytes, fetch_request, fetch_response, produce_request, produce_response,
)


CLIENTS = 10
BURST = 100
ROUNDS = 3


def publish(address, start, writer):
    delivered = []
    errors = []
    expected = [f"{writer}:{i}".encode() for i in range(ROUNDS * BURST)]

    def delivery(error, message):
        if error is not None:
            errors.append(error)
            return
        delivered.append((message.offset(), message.value()))

    with Producer({"bootstrap.servers": address, "message.timeout.ms": 5000}) as producer:
        for wave in range(ROUNDS):
            start.wait(timeout=5)
            for value in expected[wave * BURST:(wave + 1) * BURST]:
                producer.produce("prices", value, partition=0, on_delivery=delivery)
            assert producer.flush(6) == 0
            assert not errors
    assert [value for _, value in delivered] == expected
    assert delivered == sorted(delivered)
    return delivered


def consume(address, start, group):
    config = {
        "bootstrap.servers": address,
        "group.id": f"reader-{group}",
        "enable.auto.commit": False,
    }
    received = []
    with closing(Consumer(config)) as reader:
        reader.assign([TopicPartition("prices", 0, 1)])
        for _ in range(ROUNDS):
            start.wait(timeout=5)
            messages = reader.consume(CLIENTS * BURST, timeout=5)
            assert len(messages) == CLIENTS * BURST
            for message in messages:
                assert message.error() is None
                received.append((message.offset(), message.value()))
    return received


def test_bursts_with_one_worker_slot_and_a_stalled_reader():
    with broker("--topic", "prices", "--queue-depth", "1") as connect, connect() as slow:
        address = "127.0.0.1:%d" % slow.getpeername()[1]
        # Offset zero supplies large Fetch replies that the stalled client never drains.
        with Producer({"bootstrap.servers": address}) as seed:
            seed.produce("prices", bytes(512 * 1024), partition=0)
            assert seed.flush(5) == 0
        slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        slow.sendall(fetch_request(1, 0) * 64)
        with slow.makefile("rb", buffering=4) as stream:
            size, = struct.unpack(">i", stream.read(4))
        assert size > 512 * 1024

        start = Barrier(2 * CLIENTS)
        with ThreadPoolExecutor(2 * CLIENTS) as pool:
            readers = [pool.submit(consume, address, start, i) for i in range(CLIENTS)]
            writers = [pool.submit(publish, address, start, i) for i in range(CLIENTS)]
            acknowledged = sorted(item for writer in writers for item in writer.result())
            end = 1 + CLIENTS * BURST * ROUNDS
            assert [offset for offset, _ in acknowledged] == list(range(1, end))
            for reader in readers:
                assert reader.result() == acknowledged

        with connect() as fresh:
            fresh.sendall(fetch_request(2, end))
            expect_bytes(fresh, fetch_response(2, end))
            fresh.sendall(produce_request(3))
            expect_bytes(fresh, produce_response(3, end))
