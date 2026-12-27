#include "partition_log.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace storage {

std::int64_t PartitionLog::endOffset() const noexcept {
    if (batches_.empty()) {
        return 0;
    }
    const auto &last = batches_.back();
    return last.baseOffset + last.recordCount;
}

std::int64_t PartitionLog::append(std::vector<std::uint8_t> bytes, std::int32_t recordCount) {
    if (bytes.empty() || recordCount <= 0) {
        throw std::invalid_argument("A batch must contain at least one record");
    }
    const auto baseOffset = endOffset();
    if (baseOffset > INT64_MAX - recordCount) {
        throw std::overflow_error("Partition offset overflow");
    }
    batches_.push_back({baseOffset, recordCount, std::move(bytes)});
    return baseOffset;
}

std::span<const StoredBatch> PartitionLog::read(std::int64_t offset, std::size_t maxBytes) const {
    const auto end = endOffset();
    if (offset < 0 || offset > end) {
        throw std::out_of_range("Offset outside the partition log");
    }
    if (offset == end || maxBytes == 0) {
        return {};
    }

    const auto first = std::ranges::partition_point(batches_, [offset](const StoredBatch &batch) {
        return batch.baseOffset + batch.recordCount <= offset;
    });

    // Kafka allows the first batch to exceed the budget so a reader can make progress.
    if (first->bytes.size() > maxBytes) {
        return {first, 1};
    }
    auto last = first;
    while (last != batches_.end() && last->bytes.size() <= maxBytes) {
        maxBytes -= last->bytes.size();
        ++last;
    }
    return {first, last};
}

} // namespace storage
