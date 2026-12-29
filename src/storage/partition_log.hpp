#pragma once

#include "log_segment.hpp"

#include <deque>
#include <optional>

namespace storage {

inline constexpr std::size_t defaultSegmentBytes = 128 * 1024 * 1024;
inline constexpr std::size_t defaultIndexIntervalBytes = 4096;

class PartitionLog {
  public:
    explicit PartitionLog(const std::filesystem::path &directory,
                          std::size_t maxBatchBytes = INT32_MAX, std::int64_t baseOffset = 0,
                          std::size_t segmentBytes = defaultSegmentBytes,
                          std::size_t indexIntervalBytes = defaultIndexIntervalBytes);
    [[nodiscard]] std::int64_t endOffset() const noexcept;

    // The caller supplies a validated Kafka v2 batch and its record count.
    std::int64_t append(std::span<const std::uint8_t> bytes, std::int32_t recordCount);

    // Return whole batches, starting with the batch containing offset.
    [[nodiscard]] std::vector<StoredBatch> read(std::int64_t offset, std::size_t maxBytes) const;

  private:
    void createSegment(std::int64_t offset);

    std::int64_t startOffset_;
    std::size_t maxBatchBytes_;
    std::filesystem::path directory_;
    std::size_t segmentBytes_;
    std::size_t indexIntervalBytes_;
    std::optional<FileDescriptor> directoryLock_;
    std::deque<LogSegment> segments_;
};

} // namespace storage
