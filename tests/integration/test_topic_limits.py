import resource
import socket
import subprocess

import pytest
from confluent_kafka.admin import AdminClient, NewTopic

from helpers import (
    BROKER, PRICES, broker, expect_bytes, fetch_request, fetch_response, produce_request,
    produce_response,
)


def test_validation_and_creation_share_remaining_capacity(tmp_path):
    options = ("--data-dir", tmp_path, "--topic", "prices", "--max-topics", "2")
    with broker(*options) as connect, connect() as client:
        admin = AdminClient({"bootstrap.servers": "127.0.0.1:%d" % client.getpeername()[1]})
        for validate in (True, False):
            topics = [NewTopic(name, 1, 1) for name in ("prices", "trades", "extra")]
            results = admin.create_topics(topics, validate_only=validate)
            assert results["prices"].exception(3).args[0].code() == 36
            results["trades"].result(3)
            error = results["extra"].exception(3).args[0]
            assert error.code() == 42 and "topic limit" in error.str()
            assert (tmp_path / "trades-0").exists() == (not validate)
            assert not (tmp_path / "extra-0").exists()
        client.sendall(produce_request(1))
        expect_bytes(client, produce_response(1, 0))
        client.sendall(fetch_request(2, 0))
        expect_bytes(client, fetch_response(2, 2, PRICES))


def startup(directory, *options):
    return subprocess.run(
        [BROKER, "--port", "0", "--smoke-test", "--data-dir", directory, *options],
        capture_output=True, text=True, timeout=5,
    )


def test_default_limit_is_100_and_rejects_excess_before_creating_logs(tmp_path):
    topics = [arg for i in range(100) for arg in ("--topic", f"t{i}")]
    result = startup(tmp_path, *topics, "--topic", "extra")
    assert result.returncode == 1 and "topic limit" in result.stderr
    assert not list(tmp_path.glob("*-0"))
    assert startup(tmp_path, *topics).returncode == 0
    assert startup(tmp_path, "--max-topics", "101", "--topic", "extra").returncode == 0


def test_invalid_limit_fails_before_creating_topics(tmp_path):
    result = startup(tmp_path, "--topic", "prices", "--max-topics", "0")
    assert result.returncode == 1
    assert not (tmp_path / "prices-0").exists()


def test_impossible_connection_budget_fails_before_creating_topics(tmp_path):
    result = subprocess.run(
        ["prlimit", "--nofile=32:", "--", BROKER, "--smoke-test", "--port", "0",
         "--data-dir", tmp_path, "--topic", "prices"],
        capture_output=True, text=True, timeout=5,
    )
    assert result.returncode == 1 and "--max-connections" in result.stderr
    assert not (tmp_path / "prices-0").exists()


def test_restart_counts_distinct_topics_before_applying_retention(tmp_path):
    with broker("--data-dir", tmp_path, "--topic", "prices", "--topic", "trades",
                "--segment-bytes", "1") as connect, connect() as client:
        client.sendall(produce_request(1) + produce_request(2))
        expect_bytes(client, produce_response(1, 0) + produce_response(2, 2))

    for options in [("--max-topics", "1"), ("--max-topics", "2", "--topic", "extra")]:
        result = startup(tmp_path, "--retention-bytes", "1", *options)
        assert result.returncode == 1 and "topic limit" in result.stderr
        assert not (tmp_path / "extra-0").exists()
        assert len(list((tmp_path / "prices-0").glob("*.log"))) == 2

    assert startup(tmp_path, "--max-topics", "2", "--topic", "prices",
                   "--topic", "prices").returncode == 0


def test_low_descriptor_limit_reserves_connections_and_storage(tmp_path):
    # Set only the child's soft limit before exec.
    options = ["--data-dir", tmp_path, "--max-connections", "4", "--topic", "prices"]
    with subprocess.Popen(["prlimit", "--nofile=32:", "--", BROKER, "--port", "0", *options],
                          stdout=subprocess.PIPE, text=True) as process:
        try:
            port = int(process.stdout.readline().strip().split(":")[-1])
            admin = AdminClient({"bootstrap.servers": f"127.0.0.1:{port}"})
            results = admin.create_topics([NewTopic("trades"), NewTopic("extra")])
            results["trades"].result(3)
            error = results["extra"].exception(3).args[0]
            assert error.code() == 42 and "topic limit" in error.str()
            with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
                client.sendall(produce_request(1))
                expect_bytes(client, produce_response(1, 0))
        finally:
            process.terminate()
            process.wait(timeout=3)


def test_temporary_descriptor_exhaustion_preserves_existing_clients(tmp_path):
    options = ["--topic", "prices", "--data-dir", tmp_path, "--port", "0"]
    with subprocess.Popen([BROKER, *options], stdout=subprocess.PIPE, text=True) as process:
        try:
            port = int(process.stdout.readline().strip().split(":")[-1])
            address = ("127.0.0.1", port)
            with socket.create_connection(address, timeout=3) as existing:
                existing.sendall(produce_request(1))
                expect_bytes(existing, produce_response(1, 0))
                limits = resource.prlimit(process.pid, resource.RLIMIT_NOFILE)
                resource.prlimit(process.pid, resource.RLIMIT_NOFILE, (0, limits[1]))
                with socket.create_connection(address, timeout=3) as waiting:
                    waiting.sendall(fetch_request(2, 0))
                    waiting.settimeout(0.2)
                    with pytest.raises(socket.timeout):
                        waiting.recv(1)
                    existing.sendall(fetch_request(3, 0))
                    expect_bytes(existing, fetch_response(3, 2, PRICES))
                    resource.prlimit(process.pid, resource.RLIMIT_NOFILE, limits)
                    waiting.settimeout(3)
                    expect_bytes(waiting, fetch_response(2, 2, PRICES))
        finally:
            process.terminate()
            process.wait(timeout=3)
