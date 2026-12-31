#pragma once

#include "partition_log.hpp"

namespace storage {

class ProducerIdAllocator {
  public:
    explicit ProducerIdAllocator(const std::filesystem::path &dataDir);

    [[nodiscard]] std::int64_t allocate();
    [[nodiscard]] std::int64_t reservedLimit() const noexcept { return limit_; }
    [[nodiscard]] bool issuedThisRun(std::int64_t id) const noexcept {
        return first_ <= id && id < next_;
    }

  private:
    PartitionLog reservations_;
    std::int64_t first_ = 0;
    std::int64_t next_ = 0;
    std::int64_t limit_ = 0;
};

} // namespace storage
