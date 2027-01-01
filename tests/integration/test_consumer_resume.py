from contextlib import closing
from time import monotonic

from confluent_kafka import Consumer, TopicPartition

from helpers import broker, expect_bytes, produce_request, produce_response


def consumer(client, **options):
    return Consumer({
        "bootstrap.servers": "127.0.0.1:%d" % client.getpeername()[1],
        "group.id": "analytics",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "socket.timeout.ms": 3000,
        **options,
    })


def test_consumer_resumes_inside_a_batch_after_broker_crash(tmp_path):
    options = ("--data-dir", tmp_path, "--topic", "prices")
    with broker(*options, kill_on_exit=True) as connect, connect() as client:
        client.sendall(produce_request(1))
        expect_bytes(client, produce_response(1, 0))

        with closing(consumer(client)) as reader:
            reader.assign([TopicPartition("prices", 0)])
            first = reader.poll(3)
            assert first is not None and first.error() is None
            assert (first.offset(), first.value()) == (0, b"65000")
            saved, = reader.commit(message=first, asynchronous=False)
            assert saved.error is None and saved.offset == 1

    with broker(*options) as connect, connect() as client, closing(consumer(client)) as reader:
        reader.assign([TopicPartition("prices", 0)])
        second = reader.poll(3)
        assert second is not None and second.error() is None
        assert (second.offset(), second.value()) == (1, b"65010")


def test_subscriber_commits_and_another_member_resumes_inside_the_batch():
    with broker("--topic", "prices") as connect, connect() as client:
        client.sendall(produce_request(1))
        expect_bytes(client, produce_response(1, 0))

        with closing(consumer(client)) as first:
            first.subscribe(["prices"])
            record = first.poll(5)
            assert record is not None and record.error() is None
            assert (record.partition(), record.offset(), record.value()) == (0, 0, b"65000")
            saved, = first.commit(message=record, asynchronous=False)
            assert saved.error is None and saved.offset == 1

        with closing(consumer(client)) as second:
            second.subscribe(["prices"])
            record = second.poll(5)
            assert record is not None and record.error() is None
            assert (record.partition(), record.offset(), record.value()) == (0, 1, b"65010")


def test_live_subscriber_takes_over_at_the_departing_members_committed_offset():
    topics = ["prices", "trades"]
    options = {"partition.assignment.strategy": "roundrobin", "heartbeat.interval.ms": 250}

    def wait_for_assignment(*readers):
        assigned = []
        deadline = monotonic() + 5
        while monotonic() < deadline:
            for reader in readers:
                assert reader.poll(0.05) is None
            assigned = [[p.topic for p in reader.assignment()] for reader in readers]
            if all(assigned) and sorted(topic for group in assigned for topic in group) == topics:
                return assigned
        raise AssertionError(f"Unexpected assignments: {assigned}")

    with broker("--topic", "prices", "--topic", "trades") as connect, connect() as client:
        with closing(consumer(client, **options)) as first:
            first.subscribe(topics)
            wait_for_assignment(first)
            with closing(consumer(client, **options)) as second:
                second.subscribe(topics)
                _, (topic,) = wait_for_assignment(first, second)
                client.sendall(produce_request(1, topic=topic.encode()))
                expect_bytes(client, produce_response(1, 0, topic=topic.encode()))
                record = second.poll(5)
                assert record is not None and record.error() is None
                assert (record.topic(), record.offset()) == (topic, 0)
                saved, = second.commit(message=record, asynchronous=False)
                assert saved.error is None and saved.offset == 1

            record = first.poll(5)
            assert record is not None and record.error() is None
            assert (record.topic(), record.offset(), record.value()) == (topic, 1, b"65010")
            assert sorted(p.topic for p in first.assignment()) == topics
