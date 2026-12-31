from contextlib import closing

from confluent_kafka import Consumer, TopicPartition

from helpers import broker, expect_bytes, produce_request, produce_response


def consumer(client):
    return Consumer({
        "bootstrap.servers": "127.0.0.1:%d" % client.getpeername()[1],
        "group.id": "analytics",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "socket.timeout.ms": 3000,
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
