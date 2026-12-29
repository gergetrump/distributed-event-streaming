#include "list_offsets.hpp"
#include "partition_request.hpp"

#include <stdexcept>

namespace protocol {
namespace {

constexpr std::int16_t unknownTopicOrPartition = 3;
constexpr std::int16_t invalidRequest = 42;
constexpr std::int64_t earliest = -2;
constexpr std::int64_t latest = -1;

struct OffsetPartition {
    std::int32_t index;
    std::int64_t timestamp;

    explicit OffsetPartition(BinaryReader &reader)
        : index(reader.readInt32()), timestamp(reader.readInt64()) {}
};

} // namespace

void handleListOffsets(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker) {
    const auto replica = reader.readInt32();
    const auto isolation = reader.readByte();
    if (replica != -1 || isolation > 1) {
        throw std::invalid_argument("Invalid consumer ListOffsets request");
    }
    const auto topics = readTopics<OffsetPartition>(reader);
    constexpr std::size_t bytesPerPartition = 22;
    if (responseSize(topics, bytesPerPartition) > broker.maxFrameBytes) {
        throw std::length_error("ListOffsets response exceeds the frame limit");
    }

    writer.writeInt32(0); // throttle time
    writer.writeInt32(topics.size());
    for (const auto &topic : topics) {
        writer.writeNullableString(topic.name);
        writer.writeInt32(topic.partitions.size());
        const auto found = broker.topics.find(topic.name);
        for (const auto &partition : topic.partitions) {
            std::int16_t error = 0;
            std::int64_t offset = -1;
            if (found == broker.topics.end() || partition.index != 0) {
                error = unknownTopicOrPartition;
            } else if (partition.timestamp == earliest) {
                offset = found->second.startOffset();
            } else if (partition.timestamp == latest) {
                offset = found->second.endOffset();
            } else {
                error = invalidRequest;
            }
            writer.writeInt32(partition.index);
            writer.writeInt16(error);
            writer.writeInt64(-1); // no timestamp for earliest or latest
            writer.writeInt64(offset);
        }
    }
}

} // namespace protocol
