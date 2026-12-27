# V1 architecture

V1 is a proposed single-node broker in C++23 with one partition per topic.
The first milestone is to publish, fetch and replay one record using
`librdkafka`. That lets us use the same client to benchmark V1 and Kafka.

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

The worker answers `ApiVersions` and `Metadata` requests. It lists topics
configured at startup and returns an error for unknown topics.
Each configured topic has one in-memory log for partition 0.

One worker can check for retries, assign offsets and append batches without
locking each partition. The trade-off is that a slow disk read on one topic
can delay writes to another.

## Following a record

Suppose the broker appends a price update at offset `42`, but the producer
never receives the acknowledgement. If it retries with the same sequence
number in the same session, the broker returns `42` without appending a
second copy.

A consumer fetches the update, processes it and commits `43` as the next
offset to read. The broker stores that position separately for each group,
topic and partition. Another group can still replay `42` while the record
is retained.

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

The broker acknowledges a batch once the OS accepts the full write.
On restart, it discards an incomplete final batch and restores producer
state and committed offsets. This covers broker process crashes. A power
loss can still erase acknowledged writes.

## Kafka compatibility

V1 targets the Kafka APIs needed for topic discovery and creation,
idempotent publishing, fetching and offset commits. Consumers select
partitions explicitly. Automatic group rebalancing and transactions are
out of scope.
