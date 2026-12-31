from helpers import (
    PRICES, broker, expect_bytes, fetch_request, fetch_response,
    produce_request, produce_response, sequenced_prices, start_producer,
)


def test_retry_on_another_connection_returns_original_offset_without_appending():
    with broker("--topic", "prices") as connect:
        batch = sequenced_prices(0)
        with connect() as client:
            start_producer(client)
            client.sendall(produce_request(2, batch, acks=-1))
            expect_bytes(client, produce_response(2, 0))
        with connect() as retry:
            retry.sendall(produce_request(3, batch, acks=-1))
            expect_bytes(retry, produce_response(3, 0))
            retry.sendall(fetch_request(4, 0))
            expect_bytes(retry, fetch_response(4, 2, batch))


def test_sequences_count_records_and_rejections_do_not_advance_the_log():
    with broker("--topic", "prices") as connect, connect() as client:
        start_producer(client)
        for correlation, (sequence, offset, error) in enumerate([
            (2, -1, 45), (0, 0, 0), (1, -1, 45), (4, -1, 45),
            (2, 2, 0), (2, 2, 0), (0, -1, 45), (4, 4, 0),
        ], start=2):
            client.sendall(produce_request(correlation, sequenced_prices(sequence)))
            expect_bytes(client, produce_response(correlation, offset, error))
        client.sendall(fetch_request(10, 6))
        expect_bytes(client, fetch_response(10, 6))


def test_only_ids_issued_by_this_broker_run_with_epoch_zero_can_write(tmp_path):
    options = ("--topic", "prices", "--data-dir", tmp_path)
    with broker(*options, kill_on_exit=True) as connect, connect() as client:
        start_producer(client)
        client.sendall(produce_request(2, sequenced_prices(0, producer=1)))
        expect_bytes(client, produce_response(2, -1, error=59))
        client.sendall(produce_request(3, sequenced_prices(0, epoch=1)))
        expect_bytes(client, produce_response(3, -1, error=47))
        client.sendall(produce_request(4, sequenced_prices(0)))
        expect_bytes(client, produce_response(4, 0))

    with broker(*options) as connect, connect() as client:
        start_producer(client, 1000)
        client.sendall(produce_request(5, sequenced_prices(0)))
        expect_bytes(client, produce_response(5, -1, error=59))
        client.sendall(produce_request(6, sequenced_prices(0, producer=1000)))
        expect_bytes(client, produce_response(6, 2))


def test_interleaved_producers_and_topics_keep_independent_sequences():
    with broker("--topic", "prices", "--topic", "trades") as connect, connect() as client:
        start_producer(client)
        start_producer(client, 1)
        writes = [
            (b"prices", sequenced_prices(0), 0),
            (b"prices", sequenced_prices(0, producer=1), 2),
            (b"trades", sequenced_prices(0), 0),
            (b"prices", PRICES, 4),
            (b"prices", sequenced_prices(0), 0),
            (b"prices", sequenced_prices(2), 6),
            (b"prices", sequenced_prices(0, producer=1), 2),
            (b"trades", sequenced_prices(2), 2),
        ]
        for correlation, (topic, batch, offset) in enumerate(writes, start=2):
            client.sendall(produce_request(correlation, batch, topic=topic))
            expect_bytes(client, produce_response(correlation, offset, topic=topic))
