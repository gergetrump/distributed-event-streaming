#pragma once

#include "log_segment.hpp"

namespace storage {

class PartitionLog {
  public:
    explicit PartitionLog(const std::filesystem::path &directory,
                          std::size_t maxBatchBytes = INT32_MAX, std::int64_t baseOffset = 0);
    [[nodiscard]] std::int64_t endOffset() const noexcept;

    // The caller supplies a validated Kafka v2 batch and its record count.
    std::int64_t append(std::span<const std::uint8_t> bytes, std::int32_t recordCount);

    // Return whole batches, starting with the batch containing offset.
    [[nodiscard]] std::vector<StoredBatch> read(std::int64_t offset, std::size_t maxBytes) const;

  private:
    std::int64_t startOffset_;
    std::size_t maxBatchBytes_;
    LogSegment segment_;
};

} // namespace storage
