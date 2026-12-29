#pragma once

#include "file_descriptor.hpp"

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
               std::size_t maxBatchBytes, Mode mode);
    void seal() noexcept { file_.reset(); }

    [[nodiscard]] std::int64_t endOffset() const noexcept { return endOffset_; }
    [[nodiscard]] bool shouldRoll(std::size_t batchBytes, std::size_t limit) const noexcept;
    void append(std::span<const std::uint8_t> bytes, std::int32_t recordCount);

    // Return the budget available for the next segment, or zero if the next batch did not fit.
    [[nodiscard]] std::size_t readInto(std::int64_t offset, std::size_t maxBytes,
                                       std::vector<StoredBatch> &result) const;

  private:
    struct Entry {
        std::int64_t baseOffset;
        std::int32_t recordCount;
        std::int64_t position;
        std::size_t size;
    };

    void rebuildIndex(std::size_t maxBatchBytes, Mode mode);

    std::filesystem::path path_;
    std::optional<FileDescriptor> file_;
    std::int64_t endOffset_;
    std::int64_t fileSize_ = 0;
    bool writable_ = true;
    std::vector<Entry> index_;
};

} // namespace storage
