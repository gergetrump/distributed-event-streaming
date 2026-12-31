#include "offset_commit.hpp"
#include "partition_request.hpp"
#include "request_limits.hpp"

#include <stdexcept>
#include <system_error>

namespace protocol {
namespace {

constexpr std::int16_t unknownTopicOrPartition = 3;
constexpr std::int16_t coordinatorNotAvailable = 15;
constexpr std::int16_t illegalGeneration = 22;
constexpr std::int16_t invalidGroupId = 24;
constexpr std::int16_t unknownMemberId = 25;
constexpr std::int16_t invalidRequest = 42;
constexpr std::int16_t storageError = 56;

struct CommitPartition {
    std::int32_t index;
    std::int64_t offset;
    std::string_view metadata;

    explicit CommitPartition(BinaryReader &reader)
        : index(reader.readInt32()), offset(reader.readInt64()),
          metadata(reader.readNullableString().value_or("")) {}
};

std::int16_t commit(BrokerMetadata &broker, std::string_view group, std::string_view topic,
                    const CommitPartition &partition) {
    if (!broker.topics.contains(topic) || partition.index != 0) {
        return unknownTopicOrPartition;
    }
    if (partition.offset < 0 || !partition.metadata.empty()) {
        return invalidRequest;
    }
    if (!broker.offsets) {
        return coordinatorNotAvailable;
    }
    try {
        broker.offsets->commit(group, topic, partition.index, partition.offset);
    } catch (const std::system_error &) {
        return storageError;
    }
    return 0;
}

} // namespace

void handleOffsetCommit(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker) {
    const auto group = reader.readNullableString();
    const auto generation = reader.readInt32();
    const auto member = reader.readNullableString();
    if (!group || !member) {
        throw std::invalid_argument("Invalid OffsetCommit group");
    }
    const auto topics = readTopics<CommitPartition>(reader);
    constexpr std::size_t bytesPerPartition = 6;
    if (responseSize(topics, bytesPerPartition) > broker.maxFrameBytes) {
        throw std::length_error("OffsetCommit response exceeds the frame limit");
    }

    std::int16_t groupError = 0;
    if (!validGroupId(*group)) {
        groupError = invalidGroupId;
    } else if (generation != -1) {
        groupError = illegalGeneration;
    } else if (!member->empty()) {
        groupError = unknownMemberId;
    }

    writer.writeInt32(0); // throttle time
    writer.writeInt32(topics.size());
    for (const auto &topic : topics) {
        writer.writeNullableString(topic.name);
        writer.writeInt32(topic.partitions.size());
        for (const auto &partition : topic.partitions) {
            writer.writeInt32(partition.index);
            writer.writeInt16(groupError ? groupError
                                         : commit(broker, *group, topic.name, partition));
        }
    }
}

} // namespace protocol
