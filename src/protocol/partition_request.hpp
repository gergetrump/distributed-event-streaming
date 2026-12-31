#pragma once

#include "binary_reader.hpp"

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace protocol {

template <typename Partition> struct TopicRequest {
    std::string_view name;
    std::vector<Partition> partitions;
};

// Parse the entire frame before any writes and never allocate based on an unchecked count.
template <typename Partition>
std::vector<TopicRequest<Partition>> readTopics(BinaryReader &reader, std::int32_t count) {
    std::vector<TopicRequest<Partition>> topics;
    if (count < 0) {
        throw std::invalid_argument("Invalid topic count");
    }
    for (std::int32_t i = 0; i < count; ++i) {
        const auto name = reader.readNullableString();
        const auto partitions = reader.readInt32();
        if (!name || partitions < 0) {
            throw std::invalid_argument("Invalid topic or partition count");
        }
        auto &topic = topics.emplace_back();
        topic.name = *name;
        for (std::int32_t j = 0; j < partitions; ++j) {
            topic.partitions.emplace_back(reader);
        }
    }
    if (reader.remaining() != 0) {
        throw std::invalid_argument("Trailing bytes after topics");
    }
    return topics;
}

template <typename Partition>
std::vector<TopicRequest<Partition>> readTopics(BinaryReader &reader) {
    return readTopics<Partition>(reader, reader.readInt32());
}

// Produce v7 and Fetch v4 use 30 bytes per partition before any records.
inline constexpr std::size_t responseOverhead = 12;
inline constexpr std::size_t topicOverhead = 6;
inline constexpr std::size_t partitionOverhead = 30;
inline constexpr std::size_t singlePartitionOverhead =
    responseOverhead + topicOverhead + partitionOverhead;

template <typename Partition>
std::size_t responseSize(const std::vector<TopicRequest<Partition>> &topics,
                         std::size_t bytesPerPartition = partitionOverhead) {
    std::size_t size = responseOverhead;
    for (const auto &topic : topics) {
        size += topicOverhead + topic.name.size() + bytesPerPartition * topic.partitions.size();
    }
    return size;
}

} // namespace protocol
