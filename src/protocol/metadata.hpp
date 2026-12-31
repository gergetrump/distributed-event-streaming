#pragma once

#include "binary_reader.hpp"
#include "binary_writer.hpp"
#include "storage/offset_store.hpp"
#include "storage/partition_log.hpp"
#include "storage/producer_id_allocator.hpp"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>

namespace protocol {

inline constexpr std::int16_t metadataKey = 3;
inline constexpr std::int16_t metadataVersion = 7;

struct ProducerBatch {
    std::int32_t sequence = 0;
    std::int32_t count = 0;
    std::int64_t offset = -1;
};

struct BrokerMetadata {
    std::uint16_t port;
    std::map<std::string, storage::PartitionLog, std::less<>> topics;
    std::size_t maxFrameBytes = INT32_MAX;
    std::filesystem::path dataDir = "data";
    storage::LogConfig logConfig{};
    std::optional<storage::OffsetStore> offsets;
    std::optional<storage::ProducerIdAllocator> producerIds;

    using ProducerKey = std::tuple<std::string, std::int32_t, std::int64_t>;
    std::map<ProducerKey, ProducerBatch> lastBatches;

    void addTopic(std::string_view name);
};

bool validTopicName(std::string_view name);
void writeBrokerEndpoint(BinaryWriter &writer, const BrokerMetadata &broker);
void handleMetadata(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker);

} // namespace protocol
