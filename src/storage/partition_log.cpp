#include "partition_log.hpp"
#include "protocol/binary_writer.hpp"

#include <stdexcept>

namespace storage {

PartitionLog::PartitionLog(const std::filesystem::path &directory, std::size_t maxBatchBytes,
                           std::int64_t baseOffset)
    : startOffset_(baseOffset), maxBatchBytes_(maxBatchBytes),
      segment_(directory, baseOffset, maxBatchBytes) {}

std::int64_t PartitionLog::endOffset() const noexcept { return segment_.endOffset(); }

std::int64_t PartitionLog::append(std::span<const std::uint8_t> bytes, std::int32_t recordCount) {
    if (bytes.size() > maxBatchBytes_) {
        throw std::length_error("Batch exceeds the partition size limit");
    }
    if (bytes.size() < 16 || recordCount <= 0) {
        throw std::invalid_argument("A batch must contain at least one record");
    }
    const auto offset = endOffset();
    if (offset > INT64_MAX - recordCount) {
        throw std::overflow_error("Partition offset overflow");
    }

    // The base offset and leader epoch precede the CRC-protected portion of a v2 batch.
    protocol::BinaryWriter stored;
    stored.writeInt64(offset);
    stored.writeInt32(bytes.size() - 12);
    stored.writeInt32(0);
    stored.writeBytes(bytes.subspan(16));
    segment_.append(stored.data(), recordCount);
    return offset;
}

std::vector<StoredBatch> PartitionLog::read(std::int64_t offset, std::size_t maxBytes) const {
    if (offset < startOffset_ || offset > endOffset()) {
        throw std::out_of_range("Offset outside the partition log");
    }
    return segment_.read(offset, maxBytes);
}

} // namespace storage
