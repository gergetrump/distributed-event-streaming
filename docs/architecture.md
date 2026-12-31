# V1 architecture

The broker runs on one node with one partition per topic.
Clients using `librdkafka` can publish, fetch and replay records across restarts.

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

The worker handles `ApiVersions`, `Metadata`, `Produce`, `Fetch`, `ListOffsets`,
`FindCoordinator`, `OffsetCommit`, `OffsetFetch`, `CreateTopics` and `InitProducerId`.

One worker can check for retries, assign offsets and append batches without
locking each partition. The trade-off is that a slow disk read on one topic
can delay writes to another.

## Request limits

One small request can ask the worker to append many offsets. The broker
checks explicit topic lists and the total partition count before doing
any writes. Each has a limit of 100 entries. Repeating a topic-partition
pair or exceeding either limit closes the connection. The limits count
partitions, so a single batch can still contain thousands of records.

`CreateTopics` also allows at most 100 nested entries across assignments,
broker IDs and configuration items combined. Requests for all topics in
`Metadata` and `OffsetFetch` scan the configured topics and remain subject
to the response frame limit. With large topic counts, request subsets
if the full reply cannot fit.

`FindCoordinator`, `OffsetCommit` and `OffsetFetch` return
`INVALID_GROUP_ID` for empty group IDs or IDs longer than 255 bytes.

## Topic creation and discovery

`CreateTopics` v4 accepts one partition and one replica, or the broker
default (`-1`) for either. Manual replica assignments and per-topic
configuration are unsupported. The worker parses the whole request
before creating any topics. Each topic gets its own result.
Validation-only requests leave the disk unchanged.

The first segment identifies a topic even before its first write.
On restart the broker opens `<topic>-0` directories containing a segment
or producer snapshot. It validates each log before serving requests.
Omitting `--topic` leaves existing topics available. Metadata requests
never create topics.

## File descriptor budget

Each topic holds two descriptors for its directory lock and active segment.
At startup the broker subtracts the descriptors seen in `/proc/self/fd`,
the configured connection limit and 20 spare descriptors from the soft
`RLIMIT_NOFILE` limit. The spare capacity covers Asio, internal logs,
temporary file opens and pending connections. The remaining pairs of
descriptors set an upper bound on `--max-topics`.

Startup counts distinct stored and requested topics before applying
retention. `CreateTopics` checks the same limit in request order, including
validation-only requests. Excess topics get `INVALID_REQUEST`.
If the process or system runs out of descriptors during accept, the
network loop waits 100 ms before retrying. Existing sockets can still
make progress, though operations that need a new file can fail.

## Following a record

The broker validates the batch, assigns its first offset and appends it to
the log. With one broker, `acks=1` and `acks=all` both acknowledge a batch
once the OS accepts the full write. A power loss can still erase it.
With `acks=0` the broker sends no reply. Retrying a batch without a
producer ID can create duplicates.

A consumer that processes offset `42` requests `43` next. It can replay
the record by asking for `42` again. Fetch returns immediately without
waiting for more data. The consumer can commit `43` to save its progress.

## Storage and recovery

The record batch decoder checks the CRC32C checksum, record boundaries,
offsets and timestamps. It accepts uncompressed, non-transactional v2
producer batches and leaves keys and values in their original byte format.

`PartitionLog` assigns offsets per record. A batch of three records
starting at offset 0 gets offsets 0 through 2. A read from offset 1 returns
the whole batch so the client can skip the first record.

Each partition has a directory of segments. A directory lock prevents two
brokers from writing to the same partition. The broker appends to the newest
segment and opens older ones only for reads.

If the next batch would exceed `--segment-bytes`, the broker starts a new
segment named after the batch's first offset padded to 20 digits. A batch
can exceed the limit in an empty segment. Fetch can cross segment boundaries
using one byte budget for the entire read. Only the first batch in a
Fetch reply may exceed the client's budget. For later partitions the
worker checks the batch size before loading the full payload.

Startup checks that segment offsets are consecutive, validates the batches
and rebuilds each segment's in-memory index. Only the newest segment can
have an interrupted write. The broker removes an incomplete final batch
there and resumes at the first unused offset. Gaps, corruption, incomplete
older segments and batches too large for a single-partition Fetch reply
stop startup. If you lower `--max-frame-bytes`, leave room for the batch,
48 bytes of response fields and the topic name.

Each segment indexes its first batch, then the next batch starting at least
`--index-interval-bytes` after the last indexed position (4 KiB by default).
Each entry holds a base offset and a file position. Fetch binary searches
for the closest entry at or below the requested offset, then scans batch
headers until it finds the right batch. A larger interval saves index memory
at the cost of more scanning. Changing the interval on restart leaves the
log files unchanged.

## Size-based retention

By default the broker keeps all segments. With `--retention-bytes` set, it
counts the bytes in each partition's log files after recovery and after
each successful append. While over the limit it deletes the oldest sealed
segment and drops its index. The active segment always stays. A failed
deletion leaves the start offset unchanged and cleanup retries on the next
append or restart.

The first remaining filename gives the start offset on restart. The broker
checks for gaps between remaining segments but cannot tell whether an
earlier file expired or was removed manually.

Retention runs independently of readers. Produce v7 reports the current
start offset on success. Fetch v4 returns `OFFSET_OUT_OF_RANGE` for expired
offsets and an empty result at the end of the log.

Consumers can use `ListOffsets` v2 to find the first retained offset
(earliest, `-2`) or the next append position (latest, `-1`). If the log
holds offsets 4 through 7, these return 4 and 8. The broker reads both
positions from the partition log. Timestamp queries return `INVALID_REQUEST`.

## Consumer offset storage

Consumers use `FindCoordinator` v2 to locate the broker responsible for
their group. Every group gets broker 1 at the same address and port
reported by `Metadata`. Discovery leaves the group's saved position unchanged.

With manual assignment, `OffsetCommit` v5 uses generation `-1` and an empty
member ID. Commit metadata must be empty or null. The broker decodes the
whole request before writing and reports success or failure per partition.
A failed partition leaves its previous offset intact.

The broker opens `internal/__consumer_offsets-0` under the data directory
before accepting requests. Each commit appends one record keyed by group,
topic and partition. Its value is the next offset to read. A hash map
holds the most recent commit for each key, including resets to zero.

On restart, the broker rebuilds the map by replaying the internal log in
order. Size-based retention is disabled here because an old segment might
hold a group's only commit. Until compaction is added, the log grows with
every commit.

`OffsetFetch` v4 reads the group's saved positions from the map. A null
topic list requests all commits for configured topics. An empty list
requests none. For a requested partition, `-1` means no commit exists.
A saved offset stays unchanged even if retention has since removed that
record. The consumer decides how to handle an out-of-range fetch.

## Producer IDs

`InitProducerId` v1 assigns a non-transactional producer an ID and epoch 0.
The worker reserves 1,000 IDs at a time by appending the first ID beyond
the reserved range to `internal/producer-ids`. It can then issue IDs from
memory. On restart it skips any unused IDs to avoid reusing one that a
producer might still hold. If a log or snapshot contains an ID outside
the reserved range, startup stops. Restore the reservation journal and
topic data from the same backup.

For each producer, topic and partition, the worker remembers the latest
successful batch's first sequence number, record count and base offset.
Sequences start at zero and advance by one per record. A retry with the
same sequence range gets the original base offset. Gaps, overlaps and
older batches are rejected. This assumes one outstanding batch per
producer per partition.

On restart, each partition rebuilds producer state as it validates its
segments. Only complete batches advance the sequence. A producer ID from
a previous run is accepted only on partitions with a recovered batch for
that ID. Restarting the producer itself starts a new session. Sending the
same prices in that session can create duplicates.

Before deleting a segment that contains a producer's latest batch, the
broker saves the sequence ranges and offsets that would otherwise be lost
in `producer.snapshot`. It writes a checksummed temporary file and renames
it before deleting the segment. If the write fails, retention waits and
the accepted append still succeeds.

Retained batches take precedence over the snapshot. A corrupt snapshot
blocks startup. A retry can return an expired offset without making the
records readable again. Producer entries have no expiry yet, so memory
and snapshot size can grow with the number of producers.

## Kafka compatibility

V1 targets the Kafka APIs needed for topic discovery and creation,
idempotent publishing, fetching and offset commits. Consumers select
partitions explicitly. Automatic group rebalancing and transactions are
out of scope.
