#include "producer_id_allocator.hpp"
#include "protocol/binary_reader.hpp"
#include "protocol/binary_writer.hpp"
#include "protocol/record_batch.hpp"

#include <algorithm>
#include <stdexcept>

namespace storage {

ProducerIdAllocator::ProducerIdAllocator(const std::filesystem::path &dataDir)
    : reservations_(dataDir / "internal" / "producer-ids") {
    std::int64_t position = 0;
    while (position < reservations_.endOffset()) {
        for (const auto &batch : reservations_.read(position, 64 * 1024)) {
            const auto record = protocol::decodeSingleRecordBatch(batch.bytes, position);
            if (!record.key.empty() || record.value.size() != sizeof(std::int64_t)) {
                throw std::runtime_error("Invalid producer ID reservation");
            }
            const auto limit = protocol::BinaryReader(record.value).readInt64();
            if (limit <= limit_) {
                throw std::runtime_error("Producer ID reservation did not advance");
            }
            limit_ = limit;
            ++position;
        }
    }
    // A previous process may have issued any ID below the saved limit.
    first_ = limit_;
    next_ = limit_;
}

std::int64_t ProducerIdAllocator::allocate() {
    if (next_ == limit_) {
        constexpr std::int64_t blockSize = 1000;
        if (limit_ == INT64_MAX) {
            throw std::overflow_error("Producer IDs exhausted");
        }
        const auto limit = limit_ + std::min(blockSize, INT64_MAX - limit_);
        protocol::BinaryWriter value;
        value.writeInt64(limit);
        const auto batch = protocol::encodeSingleRecordBatch({{}, value.data()});
        reservations_.append(batch, 1);
        limit_ = limit;
    }
    return next_++;
}

} // namespace storage
