#pragma once

#include <cstdint>
#include <filesystem>
#include <map>

namespace storage {

inline constexpr auto producerSnapshot = "producer.snapshot";

struct ProducerBatch {
    std::int32_t sequence;
    std::int32_t count;
    std::int64_t offset;
};

using ProducerState = std::map<std::int64_t, ProducerBatch>;

void restoreProducers(const std::filesystem::path &directory, ProducerState &producers,
                      std::int64_t startOffset, std::int64_t endOffset);
void checkpointProducers(const std::filesystem::path &directory, const ProducerState &producers,
                         std::int64_t startOffset, std::int64_t nextStart);

} // namespace storage
