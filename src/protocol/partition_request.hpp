#pragma once

#include "binary_reader.hpp"
#include "request_limits.hpp"

#include <cstddef>
#include <cstdint>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>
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
    std::set<std::pair<std::string_view, std::int32_t>> seen;
    checkEntryCount(count);
    auto remaining = maxRequestEntries;
    for (std::int32_t i = 0; i < count; ++i) {
        const auto name = reader.readNullableString();
        const auto partitions = reader.readInt32();
        if (!name) {
            throw std::invalid_argument("Null topic name");
        }
        checkEntryCount(partitions, remaining);
        remaining -= partitions;
        auto &topic = topics.emplace_back();
        topic.name = *name;
        for (std::int32_t j = 0; j < partitions; ++j) {
            const auto &partition = topic.partitions.emplace_back(reader);
            if ((count > 1 || partitions > 1) && !seen.emplace(*name, partition.index).second) {
                throw std::invalid_argument("Duplicate topic partition");
            }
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

inline std::size_t maxFetchBatchBytes(std::size_t frameBytes, std::string_view topic) {
    const auto overhead = singlePartitionOverhead + topic.size();
    return frameBytes > overhead ? frameBytes - overhead : 0;
}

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
