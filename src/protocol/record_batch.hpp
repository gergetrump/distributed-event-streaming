#pragma once

#include <cstdint>
#include <span>

namespace protocol {

struct RecordBatch {
    std::int64_t baseTimestamp;
    std::int64_t maxTimestamp;
    std::int64_t producerId;
    std::int16_t producerEpoch;
    std::int32_t baseSequence;
    std::int32_t recordCount;
};

// Validates one uncompressed v2 producer batch without copying its records.
// Throws std::invalid_argument for malformed or unsupported input.
[[nodiscard]] RecordBatch decodeRecordBatch(std::span<const std::uint8_t> bytes);

} // namespace protocol
