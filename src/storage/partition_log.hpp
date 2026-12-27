#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace storage {

struct StoredBatch {
    std::int64_t baseOffset;
    std::int32_t recordCount;
    std::vector<std::uint8_t> bytes;
};

class PartitionLog {
  public:
    [[nodiscard]] std::int64_t endOffset() const noexcept;

    // The caller supplies the encoded batch and its validated record count.
    std::int64_t append(std::vector<std::uint8_t> bytes, std::int32_t recordCount);

    // The view starts with the batch containing offset and expires on the next append.
    [[nodiscard]] std::span<const StoredBatch> read(std::int64_t offset,
                                                    std::size_t maxBytes) const;

  private:
    std::vector<StoredBatch> batches_;
};

} // namespace storage
