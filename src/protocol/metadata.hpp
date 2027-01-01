#pragma once

#include "binary_reader.hpp"
#include "binary_writer.hpp"
#include "coordinator/consumer_group.hpp"
#include "storage/offset_store.hpp"
#include "storage/partition_log.hpp"
#include "storage/producer_id_allocator.hpp"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace protocol {

inline constexpr std::int16_t metadataKey = 3;
inline constexpr std::int16_t metadataVersion = 7;

struct BrokerMetadata {
    std::uint16_t port;
    std::map<std::string, storage::PartitionLog, std::less<>> topics;
    std::size_t maxFrameBytes = INT32_MAX;
    std::size_t maxTopics = 100;
    std::filesystem::path dataDir = "data";
    storage::LogConfig logConfig{};
    std::optional<storage::OffsetStore> offsets;
    std::optional<storage::ProducerIdAllocator> producerIds;
    std::map<std::string, coordinator::ConsumerGroup, std::less<>> groups;

    [[nodiscard]] std::filesystem::path topicDirectory(std::string_view name) const;
    void openTopics(std::span<const std::string_view> requested);
    void expireGroups();
    void addTopic(std::string_view name);
};

bool validTopicName(std::string_view name);
void writeBrokerEndpoint(BinaryWriter &writer, const BrokerMetadata &broker);
void handleMetadata(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker);

} // namespace protocol
