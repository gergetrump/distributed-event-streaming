#pragma once

#include "log_segment.hpp"
#include "protocol/record_batch.hpp"

#include <deque>
#include <optional>

namespace storage {

struct LogConfig {
    std::size_t maxBatchBytes = INT32_MAX;
    std::int64_t baseOffset = 0;
    std::size_t segmentBytes = 128 * 1024 * 1024;
    std::size_t indexIntervalBytes = 4096;
    std::uint64_t retentionBytes = UINT64_MAX;
    std::int64_t producerIdLimit = INT64_MAX;
};

class PartitionLog {
  public:
    explicit PartitionLog(const std::filesystem::path &directory, LogConfig config = {});
    explicit PartitionLog(const std::filesystem::path &directory, std::size_t maxBatchBytes,
                          std::int64_t baseOffset = 0,
                          std::size_t segmentBytes = LogConfig{}.segmentBytes,
                          std::size_t indexIntervalBytes = LogConfig{}.indexIntervalBytes)
        : PartitionLog(directory,
                       LogConfig{maxBatchBytes, baseOffset, segmentBytes, indexIntervalBytes}) {}

    [[nodiscard]] std::int64_t startOffset() const noexcept { return startOffset_; }
    [[nodiscard]] std::int64_t endOffset() const noexcept;

    [[nodiscard]] const ProducerBatch *lastBatch(std::int64_t producerId) const noexcept;

    // The caller supplies the validated Kafka v2 batch header.
    std::int64_t append(std::span<const std::uint8_t> bytes, const protocol::RecordBatch &batch);
    std::int64_t append(std::span<const std::uint8_t> bytes, std::int32_t recordCount) {
        return append(bytes, protocol::RecordBatch{0, 0, -1, -1, -1, recordCount});
    }

    // Return whole batches, starting with the batch containing offset.
    [[nodiscard]] std::vector<StoredBatch> read(std::int64_t offset, std::size_t maxBytes,
                                                bool allowOversizedFirst = true) const;

  private:
    void createSegment(std::int64_t offset);
    void applyRetention();

    std::int64_t startOffset_;
    std::uint64_t totalBytes_ = 0;
    std::filesystem::path directory_;
    LogConfig config_;
    std::optional<FileDescriptor> directoryLock_;
    ProducerState producers_;
    std::deque<LogSegment> segments_;
};

} // namespace storage
