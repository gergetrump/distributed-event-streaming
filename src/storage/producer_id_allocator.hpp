#pragma once

#include "partition_log.hpp"

namespace storage {

class ProducerIdAllocator {
  public:
    explicit ProducerIdAllocator(const std::filesystem::path &dataDir);

    [[nodiscard]] std::int64_t allocate();

  private:
    PartitionLog reservations_;
    std::int64_t next_ = 0;
    std::int64_t limit_ = 0;
};

} // namespace storage
