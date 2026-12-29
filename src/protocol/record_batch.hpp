#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>

namespace protocol {

struct UnsupportedCompression : std::invalid_argument {
    using std::invalid_argument::invalid_argument;
};

struct RecordBatch {
    std::int64_t baseTimestamp;
    std::int64_t maxTimestamp;
    std::int64_t producerId;
    std::int16_t producerEpoch;
    std::int32_t baseSequence;
    std::int32_t recordCount;
};

// Producers send base offset zero. Stored batches must match the next log offset.
// Throws std::invalid_argument for malformed or unsupported input.
[[nodiscard]] RecordBatch decodeRecordBatch(std::span<const std::uint8_t> bytes,
                                            std::int64_t expectedOffset = 0);

// Check the available fields before dropping a batch that extends past EOF.
void validateIncompleteBatch(std::span<const std::uint8_t> bytes, std::size_t declaredSize);

} // namespace protocol
