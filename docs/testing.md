# Testing the broker

## Functional testing

[GoogleTest](../tests/unit/) checks TCP framing, Kafka message encoding and
storage. [pytest](../tests/integration/) starts a local broker and exercises
the supported Kafka APIs with `librdkafka` clients and raw TCP requests.

- Create and discover topics, publish batches and replay records in offset order.
- [Rebalance two live subscribers](../tests/integration/test_consumer_resume.py) when one leaves.
- Commit consumer positions and resume from the next record, even within a batch.
- Check producer sequence numbers and recognize retries across broker restarts.
- Roll segments, rebuild sparse indexes and expire old segments without renumbering offsets.

## Failure testing

### Broker failures

| Simulation | Expected behaviour |
| --- | --- |
| [Crash during publishing](../tests/integration/test_process_crashes.py). Send 512 batches and kill the broker after reading 32 acknowledgements. | All 32 acknowledged batches survive. More may survive if the broker wrote them before the producer saw the replies. Replay must contain only whole batches in order, without gaps. |
| [Crash with two consumer groups connected](../tests/integration/test_process_crashes.py). Kill the broker after the groups commit offsets 4,000 and 7,000. | Each group resumes at its own offset and reads through offset 9,999. |
| [Crash with a live subscriber](../tests/integration/test_process_crashes.py). Restart the broker on the same port after the subscriber commits position 1 and reads offset 1. | The same client rejoins with a new member ID, receives offset 1 again and commits position 2. |
| [Partial write](../tests/integration/test_storage.py). Limit the file size so only ten bytes of the next batch fit. | The broker reports a write error. The previous batch stays readable and a retry gets the next unused offset, even after restart. |

### Client failures

| Simulation | Expected behaviour |
| --- | --- |
| [Producer crash](../tests/integration/test_process_crashes.py). Hold the acknowledgement, kill the producer and resend the price in a new session. | The same price appears at two consecutive offsets. Deduplication only applies within a producer session. |
| [Manually assigned consumer crash](../tests/integration/test_process_crashes.py). Commit offset 4,000, read 500 more prices and kill the consumer before its next commit. | The consumer resumes at 4,000 and receives those 500 prices again. |
| [Subscriber crash after commit](../tests/integration/test_process_crashes.py). Split two topics between two subscribers. Kill one after it commits position 1. | The surviving member takes over the other topic after session expiry and reads offset 1. |
| [Subscriber crash before commit](../tests/integration/test_process_crashes.py). Kill the subscriber after it reads offset 1 but before it commits position 2. | Its replacement reads offset 1 again, then offset 2. |

### Network and concurrency failures

| Simulation | Expected behaviour |
| --- | --- |
| [Lost acknowledgement](../tests/integration/test_kafka_producer.py). Drop the first reply and let the idempotent producer retry in the same session. | The broker returns the original offset and stores the batch once. |
| [Stalled reader](../tests/integration/test_concurrent_load.py). Stop reading replies while ten producers and ten other consumers share one worker slot. | All ten active consumers receive the same 3,000 records at the offsets the broker acknowledged. |

## Resource limits and validation

- [Protocol checks](../tests/integration/test_network.py) cover malformed requests, duplicate partitions, frame sizes and connection limits.
- [Capacity tests](../tests/integration/test_topic_limits.py) check topic limits and whether existing clients can still make progress when the broker runs out of file descriptors.
- [Recovery tests](../tests/integration/test_storage.py) distinguish an incomplete final write from corruption. Startup also fails if recovered producer IDs fall outside the reserved range or a stored batch cannot fit in a single-partition Fetch reply.

## Running the tests

Follow the [Linux build instructions](../README.md#build-and-test), then
run these commands from the repository root. The tests start their own brokers.

Run the full suite, including the startup check.

```sh
ctest --test-dir build --output-on-failure
```

Run just the ten scenarios, including their retry and storage variants.

```sh
.venv/bin/python -m pytest -q \
  tests/integration/test_process_crashes.py \
  tests/integration/test_kafka_producer.py \
  tests/integration/test_storage.py \
  tests/integration/test_concurrent_load.py \
  -k 'test_process_crashes or retry or failed_partial_append or stalled_reader'
```

## Testing limitations

- `SIGKILL` leaves the OS running. A power loss can erase acknowledged writes because the broker acknowledges them before forcing data to disk.
- The broker crash tests control when clients receive replies or commit offsets. They do not guarantee a crash midway through a disk write or a Fetch request.
- The stalled reader test checks progress and ordering. It provides no throughput or latency measurements.
