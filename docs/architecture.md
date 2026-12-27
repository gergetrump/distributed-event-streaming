# V1 architecture

V1 is a proposed single-node broker in C++23 with one partition per topic.
Clients using `librdkafka` can publish, fetch and replay records in memory.
The diagram shows the planned disk-backed broker.

```text
Producer ──┐
           ├── Kafka over TCP ── Network thread ── Queues ── Broker worker
Consumer ──┘                                                      │
                                                              Local disk
```

## Why one worker?

The network thread runs one Asio event loop with a coroutine per connection.
Each coroutine reads a four-byte length, checks it before allocating memory,
then reads the payload. It waits for the worker and writes the full reply
before reading another request. This keeps replies in order.

When all worker slots are busy, a connection can hold one complete request
while it waits. A slow reader holds its reply but frees the worker slot.
The connection and frame limits bound how much data can accumulate.

The worker answers `ApiVersions`, `Metadata`, `Produce` and `Fetch` requests.
Each topic configured at startup has one in-memory log for partition 0.

One worker can check for retries, assign offsets and append batches without
locking each partition. The trade-off is that a slow disk read on one topic
can delay writes to another.

## Following a record

The broker validates the batch, assigns its first offset and appends it to
the log. With one broker, `acks=1` and `acks=all` both acknowledge the
in-memory append. With `acks=0` the broker sends no reply. A retry can
produce duplicates until producer idempotency is implemented.

A consumer that processes offset `42` requests `43` next. It can replay
the record by asking for `42` again. Fetch returns immediately without
waiting for more data. Consumers currently track their own positions.

## Storage and recovery

The record batch decoder checks the CRC32C checksum, record boundaries,
offsets and timestamps. It accepts uncompressed, non-transactional v2
producer batches and leaves keys and values in their original byte format.

The in-memory log assigns offsets per record. A batch of three records
starting at offset 0 gets offsets 0 through 2. A read from offset 1 returns
the whole batch so the client can skip the first record. Reads leave the
log unchanged. Restarting the broker clears it.

The planned disk format stores Kafka record batches in append-only segments.
A sparse index maps offsets to file positions. Retention removes old
segments without renumbering the remaining records.

With persistence, the broker will acknowledge a batch once the OS accepts the full write.
On restart, it discards an incomplete final batch and restores producer
state and committed offsets. This covers broker process crashes. A power
loss can still erase acknowledged writes.

## Kafka compatibility

V1 targets the Kafka APIs needed for topic discovery and creation,
idempotent publishing, fetching and offset commits. Consumers select
partitions explicitly. Automatic group rebalancing and transactions are
out of scope.
