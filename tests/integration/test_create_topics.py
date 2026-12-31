import struct
import subprocess

from confluent_kafka.admin import AdminClient, NewTopic

from helpers import (
    BROKER, PRICES, broker, expect_bytes, fetch_request, fetch_response, frame,
    produce_request, produce_response,
)


def admin(client):
    return AdminClient({"bootstrap.servers": "127.0.0.1:%d" % client.getpeername()[1]})


def test_kafka_admin_creates_topic_and_publishes_without_restart():
    with broker() as connect, connect() as client:
        controller = admin(client)
        topic = NewTopic("prices", num_partitions=1, replication_factor=1)
        result = controller.create_topics([topic], request_timeout=3)
        result["prices"].result(timeout=4)
        metadata = controller.list_topics(timeout=3)
        assert list(metadata.topics["prices"].partitions) == [0]
        client.sendall(produce_request(1))
        expect_bytes(client, produce_response(1, 0))


def test_restart_discovers_created_and_startup_topics_without_flags(tmp_path):
    options = ("--data-dir", tmp_path)
    with broker(*options, "--topic", "news", kill_on_exit=True) as connect, connect() as client:
        controller = admin(client)
        result = controller.create_topics([NewTopic(name, 1, 1) for name in ("prices", "trades")])
        for future in result.values():
            future.result(timeout=3)
        client.sendall(produce_request(1))
        expect_bytes(client, produce_response(1, 0))

    (tmp_path / "unused-0").mkdir()
    (tmp_path / "unused-0" / "debug.log").write_text("unrelated")
    (tmp_path / "link-0").symlink_to(tmp_path / "prices-0")
    with broker(*options) as connect, connect() as client:
        assert set(admin(client).list_topics(timeout=3).topics) == {"prices", "news", "trades"}
        client.sendall(fetch_request(2, 0))
        expect_bytes(client, fetch_response(2, 2, PRICES))
        client.sendall(produce_request(3))
        expect_bytes(client, produce_response(3, 2))


def test_admin_validation_defaults_and_per_topic_errors(tmp_path):
    with broker("--data-dir", tmp_path, "--topic", "existing") as connect, connect() as client:
        controller = admin(client)
        controller.create_topics([NewTopic("prices")], validate_only=True)["prices"].result(3)
        assert not (tmp_path / "prices-0").exists()
        topics = [
            NewTopic("prices"), NewTopic("existing", 1, 1), NewTopic("bad/name", 1, 1),
            NewTopic("__consumer_offsets", 1, 1), NewTopic("two", 2, 1), NewTopic("copies", 1, 2),
            NewTopic("settings", 1, 1, config={"retention.ms": "5000"}),
            NewTopic("manual", num_partitions=1, replica_assignment=[[1]]),
        ]
        results = controller.create_topics(topics, request_timeout=3)
        results["prices"].result(4)
        for name, code in {"existing": 36, "bad/name": 17, "__consumer_offsets": 17,
                           "two": 37, "copies": 38, "settings": 40, "manual": 39}.items():
            assert results[name].exception(3).args[0].code() == code
        assert set(controller.list_topics(timeout=3).topics) == {"existing", "prices"}


def test_storage_conflict_does_not_create_topic_or_block_other_topics(tmp_path):
    (tmp_path / "occupied-0").write_bytes(b"keep")
    (tmp_path / "unrelated-0").mkdir()
    (tmp_path / "unrelated-0" / "notes.txt").write_text("keep")
    with broker("--data-dir", tmp_path) as connect, connect() as client:
        controller = admin(client)
        names = ["occupied", "unrelated", "prices"]
        results = controller.create_topics([NewTopic(name, 1, 1) for name in names])
        results["prices"].result(3)
        for name in names[:2]:
            assert results[name].exception(3).args[0].code() == 56
        assert set(controller.list_topics(timeout=3).topics) == {"prices"}
        assert (tmp_path / "occupied-0").read_bytes() == b"keep"
        assert not list((tmp_path / "unrelated-0").glob("*.log"))


def test_repeated_names_and_truncated_requests_never_create_the_topic(tmp_path):
    header = struct.pack(">hhihi", 19, 4, 1, -1, 2)
    topic = struct.pack(">h6sihii", 6, b"prices", 1, 1, 0, 0)
    with broker("--data-dir", tmp_path) as connect:
        with connect() as client:
            client.sendall(frame(header + topic + topic[:-1]))
            assert client.recv(1) == b""
            assert not (tmp_path / "prices-0").exists()
        with connect() as client:
            client.sendall(frame(header + topic * 2 + struct.pack(">i?", 5000, False)))
            error = struct.pack(">h6shh", 6, b"prices", 42, -1)
            expect_bytes(client, frame(struct.pack(">iii", 1, 0, 2) + error * 2))
            assert not (tmp_path / "prices-0").exists()


def test_discovery_fails_on_corrupt_segment_even_without_topic_flag(tmp_path):
    directory = tmp_path / "prices-0"
    directory.mkdir()
    segment = directory / "00000000000000000000.log"
    damaged = PRICES[:-1] + b"\x01"
    segment.write_bytes(damaged)
    result = subprocess.run(
        [BROKER, "--port", "0", "--smoke-test", "--data-dir", tmp_path],
        capture_output=True, text=True, timeout=3,
    )
    assert result.returncode == 1
    assert str(segment) in result.stderr
    assert segment.read_bytes() == damaged


def test_excess_topic_entries_rejected_before_creation(tmp_path):
    header = struct.pack(">hhihi", 19, 4, 1, -1, 101)
    topics = b"".join(struct.pack(">h3sihii", 3, f"{i:03}".encode(), 1, 1, 0, 0)
                      for i in range(101))
    with broker("--data-dir", tmp_path, "--max-topics", "101") as connect, connect() as client:
        client.sendall(frame(header + topics + struct.pack(">i?", 5000, False)))
        assert client.recv(1) == b""
    assert not list(tmp_path.glob("*-0"))


def test_create_topics_limits_nested_entries_across_topics(tmp_path):
    header = struct.pack(">hhihi", 19, 4, 1, -1, 3)
    valid = struct.pack(">h6sihii", 6, b"prices", 1, 1, 0, 0)
    config = struct.pack(">h1sh", 1, b"x", -1)
    others = b"".join(struct.pack(">h1sihii", 1, name, 1, 1, 0, 51) + config * 51
                      for name in (b"a", b"b"))
    with broker("--data-dir", tmp_path) as connect, connect() as client:
        client.sendall(frame(header + valid + others + struct.pack(">i?", 5000, False)))
        assert client.recv(1) == b""
    assert not (tmp_path / "prices-0").exists()
