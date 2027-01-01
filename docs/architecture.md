# Broker architecture

## Why one worker?

An Asio event loop manages TCP connections. Each connection checks the
four-byte frame length before allocating a buffer. It reads one request,
waits for the worker and writes the reply before reading the next request.
This keeps replies in order.

The worker owns the logs. It can check a producer's sequence, assign an
offset and append a batch without taking a lock between steps. A slow
disk operation can delay every topic. A slow client releases its worker
slot before the network thread writes the reply.

When the queue fills, each connection can hold one request while waiting.
Connection and frame limits bound the memory used by waiting clients.

## Storage and indexing

Creating a topic creates an empty segment under `<topic>-0`. The broker
discovers topics on restart even if they have no records. A directory lock
prevents two brokers from writing to the same partition.

The worker checks the CRC32C checksum, record boundaries, offsets and
timestamps of each Kafka v2 batch. A batch of three records starting at
offset 0 gets offsets 0 through 2. Fetching offset 1 returns the whole
batch so the client can skip record 0.

Each segment filename gives its first offset. If a batch would push the
active segment over its target size, the broker opens a new segment.
A batch can exceed the target in an empty segment. Older segments open
only for reads.

A sparse in-memory index maps selected batch offsets to file positions.
Fetch finds the closest indexed offset at or below the requested one,
then scans batch headers. Wider spacing saves memory but requires more
scanning. Only the first batch in a reply may exceed the client's byte
budget, so a consumer can make progress even with a small budget.

## Crash recovery

With one broker, `acks=1` and `acks=all` both acknowledge a batch once
the OS accepts the full write. A power loss can still erase it. With
`acks=0` the broker sends no reply.

Startup validates the segments and rebuilds their indexes. An interrupted
append can leave an incomplete batch at the end of the newest segment.
The broker removes that tail and resumes at the first unused offset.
Gaps between segments, detected corruption or an incomplete older segment
stop startup.

Lowering `--max-frame-bytes` can also prevent startup. Each stored batch
must fit in a single-partition Fetch reply, including 48 bytes of response
fields and the topic name.

## Producer retries

The broker reserves blocks of 1,000 producer IDs in `internal/producer-ids`.
After restart it skips unused IDs to avoid assigning an ID a client might
still hold. Startup stops if a recovered ID falls outside the reserved
range. Restore the journal and topic data from the same backup.

For each producer and partition, the worker remembers the latest batch's
sequence range and base offset. A retry of that range gets the original
offset. The broker rejects gaps, overlaps and older batches. A new producer
session can write the same records again.

On restart, retained batches rebuild producer state. Before deleting a
producer's latest batch, the broker saves its state in `producer.snapshot`.
If the snapshot write fails, deletion waits. Retained batches take
precedence over the snapshot. This lets a retry return the original offset
even after the records expire. Producer entries have no expiry, so memory
and snapshot size grow with the number of producers.

## Consumer offsets

After processing offset 42, a consumer commits 43, the next offset to read.
The broker appends each commit to `internal/__consumer_offsets-0`, keyed by
group, topic and partition. A hash map serves the latest position for each
key. Startup rebuilds it by replaying the log.

An old segment may hold a group's only commit. This internal log therefore
has no size-based retention and grows with every commit until compaction
is implemented.

## Retention

By default the broker keeps all records. Setting `--retention-bytes`
**permanently deletes old segments** from each user partition on startup
and after appends, even when consumers are behind. The active segment stays.
Failed deletions retry on the next append or restart.

Offsets stay unchanged. Fetch returns `OFFSET_OUT_OF_RANGE` for expired
offsets and an empty result at the end. If offsets 4 through 7 remain,
`ListOffsets` returns 4 for earliest and 8 for latest.

## Resource limits

Each topic needs two file descriptors for its directory lock and active
segment. The broker lowers the topic limit if the Linux soft limit cannot
cover existing descriptors, configured connections and 20 spare descriptors.
If accepting a connection exhausts descriptors, the event loop retries
after 100 ms so existing clients can continue.

A small request can trigger many writes. The broker checks explicit lists
before writing and closes the connection for duplicate topic-partition
pairs, more than 100 topics or more than 100 total partition entries.
`CreateTopics` also limits nested entries to 100 combined. All-topic replies
must fit the frame limit. Request subsets if necessary.

## Kafka compatibility

| Operation | Supported API versions |
| --- | --- |
| Discovery | `ApiVersions` v0–4, `Metadata` v7 |
| Topics | `CreateTopics` v4, one partition and one replica |
| Publishing | `Produce` v7, `InitProducerId` v1 |
| Reading | `Fetch` v4 (immediate), `ListOffsets` v2 (earliest and latest) |
| Classic groups | `JoinGroup` v3, `SyncGroup` v2, `Heartbeat` v2, `LeaveGroup` v1–2 |
| Consumer positions | `FindCoordinator` v2, `OffsetCommit` v5, `OffsetFetch` v4 |

Use uncompressed, non-transactional batches. For idempotent publishing
with `librdkafka`, set `enable.idempotence=true` and
`max.in.flight.requests.per.connection=1`.

Use `subscribe()` with the classic group protocol or assign partition 0
manually. To resume, reuse the group ID (1–255 bytes) and omit the
starting offset. Set `auto.offset.reset=earliest` to read from
the first available record when there is no valid commit. Commit metadata
must be empty or null.

### Consumer groups

The broker supports dynamic membership with the classic group protocol.
Static membership and the newer consumer group protocol (KIP-848) are
unsupported.

Direct [JoinGroup v3 tests](../tests/integration/test_join_group.py) cover
member registration, leader selection and protocol negotiation. A new
member waits for existing members to rejoin without holding a worker slot.
The broker excludes members that miss the rebalance deadline. Only the
leader receives the member list.

With [SyncGroup v2](../tests/integration/test_sync_group.py), the leader
submits assignments for the current generation. Each member receives its
own bytes, or an empty assignment if omitted. Early followers wait without
holding a worker slot. A new rebalance or a missed assignment deadline
wakes them with `REBALANCE_IN_PROGRESS`. Retries in a stable generation
return the saved assignment.

[Heartbeat v2](../tests/integration/test_heartbeat.py) renews a member's
session only for the current generation. The worker checks deadlines
even when no requests arrive. If a member expires, the remaining members
must rejoin. Their next heartbeat returns `REBALANCE_IN_PROGRESS`.

[LeaveGroup v1–2](../tests/integration/test_leave_group.py) removes one
member immediately. Remaining members rebalance without waiting for
session expiry. When the last member leaves, the broker frees the group
slot and keeps its committed offsets.

[OffsetCommit v5](../tests/integration/test_offset_commit.py) checks the
member ID and generation before writing. Current members can still commit
while the group collects rejoins. Once the generation changes, the broker
rejects commits until the leader submits assignments. Manual commits
require an empty group.

Membership and assignments live in memory. The broker allows 100 groups
with up to 100 members each. Session timeouts must be 6 seconds to 30
minutes. Restarting the broker clears membership and assignments.
Committed offsets survive. A [live subscriber](../tests/integration/test_process_crashes.py)
rejoins with a new member ID and can receive uncommitted records again.

The [subscription tests](../tests/integration/test_consumer_resume.py)
use `librdkafka` with two single-partition topics and the round-robin
assignor. When one consumer leaves, the other resumes its topic at the
committed offset. With one topic, only one member gets a partition.

## Broker options

| Option | Default | Meaning |
|---|---:|---|
| `--port` | 9092 | Loopback port. Use 0 to choose a free port. |
| `--topic` | None | Create or open a topic at startup. Repeat for more topics. |
| `--data-dir` | `./data` | Root directory for partition logs. |
| `--max-topics` | 100 | Maximum number of distinct user topics, including stored topics. |
| `--max-connections` | 128 | Maximum active clients |
| `--max-frame-bytes` | 1048576 | Maximum payload size |
| `--segment-bytes` | 134217728 | Target file size per segment (128 MiB) |
| `--retention-bytes` | Unlimited | Positive byte limit per partition. Removes oldest sealed segments first. |
| `--index-interval-bytes` | 4096 | Minimum bytes between indexed batch starts. Larger values save memory but increase scanning. |
| `--queue-depth` | 32 | Maximum requests submitted to the worker at once |
| `--timeout-ms` | 30000 | Deadline per header read, body read or write |

For transport tests, use `--framed-echo` for length-prefixed messages or
`--raw-echo` for plain text.
