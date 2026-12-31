#pragma once

#include "partition_log.hpp"

#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace storage {

class OffsetStore {
  public:
    explicit OffsetStore(const std::filesystem::path &dataDir, LogConfig config = {});

    void commit(std::string_view group, std::string_view topic, std::int32_t partition,
                std::int64_t nextOffset);
    [[nodiscard]] std::optional<std::int64_t> fetch(std::string_view group, std::string_view topic,
                                                    std::int32_t partition) const;

  private:
    PartitionLog log_;
    std::unordered_map<std::string, std::int64_t> offsets_;
};

} // namespace storage
