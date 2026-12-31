import struct
from contextlib import closing, contextmanager, nullcontext
from socketserver import StreamRequestHandler, ThreadingTCPServer
from threading import Thread

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition

from helpers import broker, expect_bytes, fetch_request, fetch_response, frame, produce_response


def read_frame(stream):
    prefix = stream.read(4)
    if not prefix:
        return None
    size, = struct.unpack(">i", prefix)
    return stream.read(size)


@contextmanager
def drop_first_ack(connect):
    replies = []

    class Proxy(StreamRequestHandler):
        def handle(self):
            with connect() as upstream, upstream.makefile("rb") as reader:
                while request := read_frame(self.rfile):
                    upstream.sendall(frame(request))
                    response = read_frame(reader)
                    key, _, correlation = struct.unpack_from(">hhi", request)
                    if key == 3:
                        # Keep the client on the proxy after Metadata discovers the broker.
                        address = b"127.0.0.1" + struct.pack(">i", upstream.getpeername()[1])
                        response = response.replace(address, b"127.0.0.1" + struct.pack(">i", port))
                    if key == 0:
                        replies.append((correlation, frame(response)))
                        if len(replies) == 1:
                            return
                    self.wfile.write(frame(response))

    with ThreadingTCPServer(("127.0.0.1", 0), Proxy) as server:
        port = server.server_address[1]
        thread = Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            yield f"127.0.0.1:{port}"
        finally:
            server.shutdown()
            thread.join()

    assert len(replies) == 4
    for (correlation, response), offset in zip(replies, [0, 0, 1, 2]):
        assert response == produce_response(correlation, offset)


@pytest.mark.parametrize("idempotent", [False, True], ids=["ordinary", "retry-lost-ack"])
def test_kafka_producer_delivers_prices_in_order(idempotent):
    with broker("--topic", "prices") as connect, connect() as client:
        address = "127.0.0.1:%d" % client.getpeername()[1]
        config = {
            "enable.idempotence": idempotent,
            "compression.type": "none",
            "message.timeout.ms": 3000,
        }
        if idempotent:
            config["max.in.flight.requests.per.connection"] = 1

        delivered = []

        def delivery(error, message):
            delivered.append((error, message))

        prices = [b"65000", b"65010", b"65000"]
        route = drop_first_ack(connect) if idempotent else nullcontext(address)
        with route as endpoint, Producer({**config, "bootstrap.servers": endpoint}) as producer:
            for price in prices:
                producer.produce("prices", price, partition=0, on_delivery=delivery)
                assert producer.flush(4) == 0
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
