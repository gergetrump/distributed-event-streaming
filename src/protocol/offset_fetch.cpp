#include "offset_fetch.hpp"
#include "partition_request.hpp"
#include "request_limits.hpp"

#include <stdexcept>
#include <utility>
#include <vector>

namespace protocol {
namespace {

constexpr std::int16_t coordinatorNotAvailable = 15;
constexpr std::int16_t invalidGroupId = 24;

constexpr std::size_t groupErrorBytes = 2;
constexpr std::size_t bytesPerPartition = 16;

void checkSize(std::size_t bytes, const BrokerMetadata &broker) {
    if (bytes + groupErrorBytes > broker.maxFrameBytes) {
        throw std::length_error("OffsetFetch response exceeds the frame limit");
    }
}

struct FetchPartition {
    std::int32_t index;

    explicit FetchPartition(BinaryReader &reader) : index(reader.readInt32()) {}
};

void writePartition(BinaryWriter &writer, std::int32_t index, std::int64_t offset) {
    writer.writeInt32(index);
    writer.writeInt64(offset);
    writer.writeNullableString("");
    writer.writeInt16(0);
}

void writeAllOffsets(BinaryWriter &writer, const BrokerMetadata &broker, std::string_view group) {
    std::vector<std::pair<std::string_view, std::int64_t>> offsets;
    auto size = responseOverhead;
    for (const auto &[name, log] : broker.topics) {
        if (const auto offset = broker.offsets->fetch(group, name, 0)) {
            size += topicOverhead + name.size() + bytesPerPartition;
            checkSize(size, broker);
            offsets.emplace_back(name, *offset);
        }
    }

    writer.writeInt32(offsets.size());
    for (const auto &[name, offset] : offsets) {
        writer.writeNullableString(name);
        writer.writeInt32(1);
        writePartition(writer, 0, offset);
    }
}

} // namespace

void handleOffsetFetch(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker) {
    const auto group = reader.readNullableString();
    if (!group) {
        throw std::invalid_argument("Null OffsetFetch group");
    }
    const auto count = reader.readInt32();
    const bool all = count == -1;
    const auto topics = readTopics<FetchPartition>(reader, all ? 0 : count);

    checkSize(responseOverhead, broker);
    writer.writeInt32(0); // throttle time
    const bool validGroup = validGroupId(*group);
    if (!validGroup || !broker.offsets) {
        writer.writeInt32(0);
        writer.writeInt16(validGroup ? coordinatorNotAvailable : invalidGroupId);
        return;
    }
    if (all) {
        writeAllOffsets(writer, broker, *group);
        writer.writeInt16(0);
        return;
    }
    checkSize(responseSize(topics, bytesPerPartition), broker);
    writer.writeInt32(topics.size());
    for (const auto &topic : topics) {
        writer.writeNullableString(topic.name);
        writer.writeInt32(topic.partitions.size());
        const auto offset = broker.topics.contains(topic.name)
                                ? broker.offsets->fetch(*group, topic.name, 0).value_or(-1)
                                : -1;
        for (const auto &partition : topic.partitions) {
            writePartition(writer, partition.index, partition.index == 0 ? offset : -1);
        }
    }
    writer.writeInt16(0); // group error
}

} // namespace protocol
