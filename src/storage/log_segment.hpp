#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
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
    LogSegment(const std::filesystem::path &directory, std::int64_t baseOffset,
               std::size_t maxBatchBytes);
    ~LogSegment();
    LogSegment(const LogSegment &) = delete;
    LogSegment &operator=(const LogSegment &) = delete;

    [[nodiscard]] std::int64_t endOffset() const noexcept { return endOffset_; }
    void append(std::span<const std::uint8_t> bytes, std::int32_t recordCount);
    [[nodiscard]] std::vector<StoredBatch> read(std::int64_t offset, std::size_t maxBytes) const;

  private:
    struct Entry {
        std::int64_t baseOffset;
        std::int32_t recordCount;
        std::int64_t position;
        std::size_t size;
    };

    void rebuildIndex(std::size_t maxBatchBytes);

    int fd_;
    std::int64_t endOffset_;
    std::int64_t fileSize_ = 0;
    bool writable_ = true;
    std::vector<Entry> index_;
};

} // namespace storage
