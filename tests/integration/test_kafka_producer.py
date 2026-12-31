from contextlib import closing, nullcontext

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition

from ack_proxy import drop_first_ack
from helpers import broker, expect_bytes, fetch_request, fetch_response, produce_response


@pytest.mark.parametrize("idempotent, batch_size", [
    pytest.param(False, 1, id="ordinary"),
    pytest.param(True, 1, id="retry-single"),
    pytest.param(True, 2, id="retry-batch"),
])
def test_kafka_producer_delivers_prices_in_order(idempotent, batch_size):
    with broker("--topic", "prices") as connect, connect() as client:
        address = "127.0.0.1:%d" % client.getpeername()[1]
        config = {
            "enable.idempotence": idempotent,
            "compression.type": "none",
            "message.timeout.ms": 3000,
        }
        if batch_size > 1:
            config["linger.ms"] = 200
        if idempotent:
            config["max.in.flight.requests.per.connection"] = 1

        delivered = []

        def delivery(error, message):
            delivered.append((error, message))

        prices = [b"65000", b"65010", b"65000"]
        replies = []
        route = drop_first_ack(connect, replies) if idempotent else nullcontext(address)
        with route as endpoint, Producer({**config, "bootstrap.servers": endpoint}) as producer:
            for start in range(0, len(prices), batch_size):
                for price in prices[start:start + batch_size]:
                    producer.produce("prices", price, partition=0, on_delivery=delivery)
                assert producer.flush(4) == 0
        if idempotent:
            # The first reply was dropped. Its retry must return the same base offset.
            expected = [0, 0, 1, 2] if batch_size == 1 else [0, 0, 2]
            for (correlation, response), offset in zip(replies, expected, strict=True):
                assert response == produce_response(correlation, offset)
        assert [error for error, _ in delivered] == [None] * 3
        assert [message.offset() for _, message in delivered] == [0, 1, 2]

        with closing(Consumer({
            "bootstrap.servers": address, "group.id": "prices-reader",
            "enable.auto.commit": False,
        })) as reader:
            reader.assign([TopicPartition("prices", 0, 0)])
            for offset, price in enumerate(prices):
                message = reader.poll(3)
                assert message is not None and message.error() is None
                assert (message.offset(), message.value()) == (offset, price)

        client.sendall(fetch_request(1, 3))
        expect_bytes(client, fetch_response(1, 3))
