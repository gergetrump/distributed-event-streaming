#include "fetch.hpp"
#include "partition_request.hpp"

#include <algorithm>
#include <stdexcept>
#include <vector>

namespace protocol {
namespace {

constexpr std::int16_t offsetOutOfRange = 1;
constexpr std::int16_t unknownTopicOrPartition = 3;
constexpr std::int16_t messageTooLarge = 10;
constexpr std::int16_t invalidRequest = 42;

struct FetchPartition {
    std::int32_t index;
    std::int64_t offset;
    std::int32_t maxBytes;

    explicit FetchPartition(BinaryReader &reader)
        : index(reader.readInt32()), offset(reader.readInt64()), maxBytes(reader.readInt32()) {}
};

struct FetchBudget {
    std::size_t requested;
    std::size_t available;
    bool firstBatch = true;
};

void writePartition(BinaryWriter &writer, const storage::PartitionLog *log,
                    const FetchPartition &partition, FetchBudget &budget) {
    std::int16_t error = 0;
    const auto end = log ? log->endOffset() : -1;
    std::vector<storage::StoredBatch> batches;
    std::size_t size = 0;
    if (!log) {
        error = unknownTopicOrPartition;
    } else if (partition.offset < log->startOffset() || partition.offset > end) {
        error = offsetOutOfRange;
    } else if (partition.maxBytes < 0) {
        error = invalidRequest;
    } else {
        const auto limit = std::min<std::size_t>(budget.requested, partition.maxBytes);
        batches = log->read(partition.offset, std::min(limit, budget.available));
        for (const auto &batch : batches) {
            size += batch.bytes.size();
        }
        // Only the first batch in the whole response can exceed a client limit.
        if (size > budget.available || (!budget.firstBatch && size > limit)) {
            if (budget.firstBatch) {
                error = messageTooLarge;
            }
            batches = {};
            size = 0;
        }
    }

    writer.writeInt32(partition.index);
    writer.writeInt16(error);
    writer.writeInt64(end); // high watermark
    writer.writeInt64(end); // last stable offset
    writer.writeInt32(-1);  // no aborted transactions
    writer.writeInt32(size);
    for (const auto &batch : batches) {
        writer.writeBytes(batch.bytes);
    }
    budget.requested -= std::min(budget.requested, size);
    budget.available -= size;
    if (size != 0) {
        budget.firstBatch = false;
    }
}

} // namespace

void handleFetch(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker) {
    const auto replica = reader.readInt32();
    const auto maxWait = reader.readInt32();
    const auto minBytes = reader.readInt32();
    const auto maxBytes = reader.readInt32();
    const auto isolation = reader.readByte();
    if (replica != -1 || maxWait < 0 || minBytes < 0 || maxBytes < 0 || isolation > 1) {
        throw std::invalid_argument("Invalid consumer Fetch request");
    }
    const auto topics = readTopics<FetchPartition>(reader);
    const auto overhead = responseSize(topics);
    if (overhead > broker.maxFrameBytes) {
        throw std::length_error("Fetch response exceeds the frame limit");
    }
    FetchBudget budget{static_cast<std::size_t>(maxBytes), broker.maxFrameBytes - overhead};

    writer.writeInt32(0); // throttle time
    writer.writeInt32(topics.size());
    for (const auto &topic : topics) {
        writer.writeNullableString(topic.name);
        writer.writeInt32(topic.partitions.size());
        const auto found = broker.topics.find(topic.name);
        for (const auto &partition : topic.partitions) {
            const bool known = found != broker.topics.end() && partition.index == 0;
            writePartition(writer, known ? &found->second : nullptr, partition, budget);
        }
    }
}

} // namespace protocol
