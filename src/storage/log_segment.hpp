#pragma once

#include "file_descriptor.hpp"
#include "offset_index.hpp"
#include "producer_state.hpp"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <vector>

namespace storage {

struct StoredBatch {
    std::int64_t baseOffset;
    std::int32_t recordCount;
    std::vector<std::uint8_t> bytes;
};

class LogSegment {
  public:
    enum class Mode { Create, Active, Sealed };
    LogSegment(const std::filesystem::path &path, std::int64_t baseOffset,
               std::size_t maxBatchBytes, Mode mode, std::size_t indexIntervalBytes,
               ProducerState &producers);
    void seal() noexcept { file_.reset(); }

    [[nodiscard]] std::int64_t endOffset() const noexcept { return endOffset_; }
    [[nodiscard]] std::uint64_t sizeBytes() const noexcept { return fileSize_; }
    [[nodiscard]] const std::filesystem::path &path() const noexcept { return path_; }
    [[nodiscard]] bool shouldRoll(std::size_t batchBytes, std::size_t limit) const noexcept;
    void append(std::span<const std::uint8_t> bytes, std::int32_t recordCount);

    // Return the budget available for the next segment, or zero if the next batch did not fit.
    [[nodiscard]] std::size_t readInto(std::int64_t offset, std::size_t maxBytes,
                                       std::vector<StoredBatch> &result,
                                       bool allowOversizedFirst) const;

  private:
    void rebuildIndex(Mode mode, ProducerState &producers);

    std::filesystem::path path_;
    std::optional<FileDescriptor> file_;
    std::int64_t endOffset_;
    std::int64_t fileSize_ = 0;
    bool writable_ = true;
    std::size_t maxBatchBytes_;
    OffsetIndex index_;
};

} // namespace storage
