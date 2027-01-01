import multiprocessing
import signal
from contextlib import ExitStack, closing, contextmanager
from threading import Event
from time import monotonic

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from ack_proxy import drop_first_ack
from helpers import (
    broker, expect_bytes, fetch_request, fetch_response, produce_request, produce_response,
    numbered_prices,
)


def endpoint(connect):
    with connect() as client:
        return "127.0.0.1:%d" % client.getpeername()[1]


def publish(address, count, base=0):
    delivered = []

    def delivery(error, message):
        delivered.append((error, message.offset() if error is None else None))

    with Producer({
        "bootstrap.servers": address,
        "enable.idempotence": True,
        "max.in.flight.requests.per.connection": 1,
        "message.timeout.ms": 4000,
    }) as producer:
        for number in range(count):
            producer.produce("prices", str(number), partition=0, on_delivery=delivery)
        assert producer.flush(5) == 0
    assert delivered == [(None, base + offset) for offset in range(count)]


def consumer(address, group):
    reader = Consumer({
        "bootstrap.servers": address,
        "group.id": group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "socket.timeout.ms": 3000,
    })
    reader.assign([TopicPartition("prices", 0)])
    return reader


def read_prices(reader, start, stop, timeout=3):
    for offset in range(start, stop):
        message = reader.poll(timeout)
        assert message is not None and message.error() is None
        assert (message.offset(), message.value()) == (offset, str(offset).encode())


def commit(reader, position):
    saved, = reader.commit(offsets=[TopicPartition("prices", 0, position)], asynchronous=False)
    assert saved.error is None and saved.offset == position


def test_broker_crash_preserves_two_independent_consumer_positions(tmp_path):
    options = ("--data-dir", tmp_path, "--segment-bytes", "32768")
    groups = {"analytics": 4000, "dashboard": 7000}
    # Keep both consumers connected until the broker is killed.
    with ExitStack() as clients, broker(*options, kill_on_exit=True) as connect:
        address = endpoint(connect)
        admin = AdminClient({"bootstrap.servers": address})
        admin.create_topics([NewTopic("prices", 1, 1)])["prices"].result(3)
        publish(address, 10_000)
        for group, position in groups.items():
            reader = clients.enter_context(closing(consumer(address, group)))
            read_prices(reader, 0, position)
            commit(reader, position)

    with broker(*options) as connect:
        for group, position in groups.items():
            with closing(consumer(endpoint(connect), group)) as reader:
                read_prices(reader, position, 10_000)
                bounds = reader.get_watermark_offsets(TopicPartition("prices", 0), timeout=3)
                assert bounds == (0, 10_000)


def test_broker_crash_with_produce_requests_in_flight_preserves_whole_batches(tmp_path):
    options = ("--data-dir", tmp_path, "--topic", "prices", "--segment-bytes", "1024")
    batches = [numbered_prices(first) for first in range(0, 1024, 2)]
    acknowledged = 32
    with ExitStack() as clients, broker(*options, kill_on_exit=True) as connect:
        writer = clients.enter_context(connect())
        writer.sendall(b"".join(produce_request(i, batch) for i, batch in enumerate(batches)))
        for i in range(acknowledged):
            expect_bytes(writer, produce_response(i, 2 * i))

    # Unread replies leave the tail uncertain. Only a prefix of whole batches is valid.
    with broker(*options) as connect, connect() as client:
        with closing(consumer(endpoint(connect), "audit")) as reader:
            start, end = reader.get_watermark_offsets(TopicPartition("prices", 0), timeout=3)
        assert start == 0 and 2 * acknowledged <= end <= 2 * len(batches)
        assert end % 2 == 0
        for offset in range(0, end, 2):
            batch = batches[offset // 2]
            expected = offset.to_bytes(8, "big") + batch[8:]
            client.sendall(fetch_request(offset, offset, budget=len(batch)))
            expect_bytes(client, fetch_response(offset, end, expected))


@contextmanager
def crash_client(target, *args):
    process = multiprocessing.get_context("spawn").Process(target=target, args=args)
    with closing(process):
        process.start()
        try:
            yield
        finally:
            process.kill()
            process.join(3)
            assert process.exitcode == -signal.SIGKILL


def test_producer_crash_before_ack_allows_duplicate_in_new_session():
    accepted = Event()
    release = Event()

    def hold_reply():
        accepted.set()
        release.wait(5)

    with broker("--topic", "prices") as connect:
        replies = []
        with drop_first_ack(connect, replies, hold_reply) as address:
            try:
                with crash_client(publish, address, 1):
                    assert accepted.wait(3)
                    (correlation, reply), = replies
                    assert reply == produce_response(correlation, 0)
            finally:
                release.set()

        address = endpoint(connect)
        publish(address, 1, base=1)
        with closing(consumer(address, "audit")) as reader:
            for offset in (0, 1):
                message = reader.poll(3)
                assert message is not None and message.error() is None
                assert (message.offset(), message.value()) == (offset, b"0")
            assert reader.get_watermark_offsets(TopicPartition("prices", 0), timeout=3) == (0, 2)


def consume_without_final_commit(address, processed):
    with closing(consumer(address, "analytics")) as reader:
        read_prices(reader, 0, 4000)
        commit(reader, 4000)
        read_prices(reader, 4000, 4500)
        processed.set()
        signal.pause()


def test_consumer_crash_replays_500_uncommitted_prices():
    with broker("--topic", "prices") as connect:
        address = endpoint(connect)
        publish(address, 5000)
        processed = multiprocessing.get_context("spawn").Event()
        with crash_client(consume_without_final_commit, address, processed):
            assert processed.wait(5)

        with closing(consumer(address, "analytics")) as reader:
            read_prices(reader, 4000, 5000)


def subscriber(address, topics):
    reader = Consumer({
        "bootstrap.servers": address,
        "group.id": "analytics",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 6000,
        "heartbeat.interval.ms": 250,
        "partition.assignment.strategy": "roundrobin",
    })
    reader.subscribe(topics)
    return reader


def test_live_subscriber_rejoins_after_broker_crash(tmp_path):
    options = ("--data-dir", tmp_path, "--topic", "prices")
    with ExitStack() as clients:
        with broker(*options, kill_on_exit=True) as connect:
            address = endpoint(connect)
            publish(address, 2)
            reader = clients.enter_context(closing(subscriber(address, ["prices"])))
            read_prices(reader, 0, 1)
            commit(reader, 1)
            read_prices(reader, 1, 2)
            previous = reader.memberid()
            assert previous

        with broker(*options, port=address.split(":")[1]):
            read_prices(reader, 1, 2, timeout=12)
            assert reader.memberid() and reader.memberid() != previous
            commit(reader, 2)


def process_before_crash(address, processed):
    with closing(subscriber(address, ["prices"])) as reader:
        read_prices(reader, 0, 1)
        commit(reader, 1)
        read_prices(reader, 1, 2)
        processed.set()
        signal.pause()


def test_replacement_subscriber_replays_only_uncommitted_prices():
    with broker("--topic", "prices") as connect:
        address = endpoint(connect)
        publish(address, 3)
        processed = multiprocessing.get_context("spawn").Event()
        with crash_client(process_before_crash, address, processed):
            assert processed.wait(5)

        with closing(subscriber(address, ["prices"])) as replacement:
            read_prices(replacement, 1, 3, timeout=12)
            commit(replacement, 3)


def commit_assigned_topic(address, committed):
    with closing(subscriber(address, ["prices", "trades"])) as reader:
        record = reader.poll(8)
        assert record is not None and record.error() is None
        assert (record.offset(), record.value()) == (0, b"65000")
        saved, = reader.commit(message=record, asynchronous=False)
        assert saved.error is None and saved.offset == 1
        committed.set()
        signal.pause()


def wait_for_topics(reader, count):
    deadline = monotonic() + 5
    while monotonic() < deadline:
        assert reader.poll(0.05) is None
        assigned = reader.assignment()
        if len(assigned) == count:
            return [p.topic for p in assigned]
    raise AssertionError(f"Expected {count} partitions, got {reader.assignment()}")


def test_live_subscriber_takes_over_after_session_expiry():
    topics = ["prices", "trades"]
    with broker("--topic", "prices", "--topic", "trades") as connect, connect() as client:
        address = endpoint(connect)
        with closing(subscriber(address, topics)) as survivor:
            wait_for_topics(survivor, 2)
            committed = multiprocessing.get_context("spawn").Event()
            with crash_client(commit_assigned_topic, address, committed):
                own, = wait_for_topics(survivor, 1)
                other, = set(topics) - {own}
                client.sendall(produce_request(1, topic=other.encode()))
                expect_bytes(client, produce_response(1, 0, topic=other.encode()))
                assert committed.wait(5)

            # A lost TCP connection alone must not end the six-second session.
            assert survivor.poll(1) is None
            assert [p.topic for p in survivor.assignment()] == [own]
            record = survivor.poll(12)
            assert record is not None and record.error() is None
            assert (record.topic(), record.offset(), record.value()) == (other, 1, b"65010")
            assert sorted(p.topic for p in survivor.assignment()) == topics
