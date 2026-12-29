#include "record_batch.hpp"
#include "binary_reader.hpp"

#include <crc32c/crc32c.h>

#include <algorithm>
#include <stdexcept>

namespace protocol {
namespace {

void skipNullableBytes(BinaryReader &reader) {
    const auto length = reader.readVarint();
    if (length < -1) {
        throw std::invalid_argument("Invalid nullable record field length");
    }
    if (length >= 0) {
        reader.readBytes(length);
    }
}

std::int64_t readRecord(BinaryReader &reader, std::int32_t index, std::int64_t baseTimestamp) {
    const auto length = reader.readVarint();
    if (length < 0) {
        throw std::invalid_argument("Negative record length");
    }
    BinaryReader record(reader.readBytes(length));
    if (record.readByte() != 0) {
        throw std::invalid_argument("Unsupported record attributes");
    }

    const auto delta = record.readVarlong();
    if ((index == 0 && delta != 0) || delta < -baseTimestamp || delta > INT64_MAX - baseTimestamp) {
        throw std::invalid_argument("Invalid record timestamp delta");
    }
    if (record.readVarint() != index) {
        throw std::invalid_argument("Non-sequential record offset");
    }
    skipNullableBytes(record); // key
    skipNullableBytes(record); // value

    const auto headers = record.readVarint();
    if (headers < 0) {
        throw std::invalid_argument("Negative header count");
    }
    for (std::int32_t i = 0; i < headers; ++i) {
        const auto keyLength = record.readVarint();
        if (keyLength < 0) {
            throw std::invalid_argument("Invalid header key length");
        }
        record.readBytes(keyLength);
        skipNullableBytes(record);
    }
    if (record.remaining() != 0) {
        throw std::invalid_argument("Trailing bytes in record");
    }
    return baseTimestamp + delta;
}

RecordBatch readHeader(BinaryReader &reader, std::span<const std::uint8_t> bytes,
                       std::int64_t expectedOffset) {
    if (reader.readInt64() != expectedOffset) {
        throw std::invalid_argument("Unexpected batch base offset");
    }
    const auto length = reader.readInt32();
    if (length < 0 || static_cast<std::size_t>(length) != reader.remaining()) {
        throw std::invalid_argument("Invalid batch length");
    }
    reader.readInt32(); // The broker assigns the partition leader epoch.
    if (reader.readByte() != 2) {
        throw std::invalid_argument("Expected record batch format v2");
    }

    const auto expectedCrc = static_cast<std::uint32_t>(reader.readInt32());
    const auto covered = bytes.last(reader.remaining());
    if (crc32c::Crc32c(covered.data(), covered.size()) != expectedCrc) {
        throw std::invalid_argument("Record batch checksum mismatch");
    }
    const auto attributes = reader.readInt16();
    if ((attributes & 0x07) != 0) {
        throw UnsupportedCompression("Compressed record batches are unsupported");
    }
    if (attributes != 0) {
        throw std::invalid_argument("Unsupported batch attributes");
    }

    const auto lastOffsetDelta = reader.readInt32();
    const RecordBatch batch{
        .baseTimestamp = reader.readInt64(),
        .maxTimestamp = reader.readInt64(),
        .producerId = reader.readInt64(),
        .producerEpoch = reader.readInt16(),
        .baseSequence = reader.readInt32(),
        .recordCount = reader.readInt32(),
    };
    if (batch.recordCount <= 0 || lastOffsetDelta != batch.recordCount - 1) {
        throw std::invalid_argument("Invalid record count or last offset delta");
    }
    if (batch.baseTimestamp < 0 || batch.maxTimestamp < batch.baseTimestamp) {
        throw std::invalid_argument("Invalid batch timestamps");
    }
    const bool anonymous =
        batch.producerId == -1 && batch.producerEpoch == -1 && batch.baseSequence == -1;
    const bool identified =
        batch.producerId >= 0 && batch.producerEpoch >= 0 && batch.baseSequence >= 0;
    if (!anonymous && !identified) {
        throw std::invalid_argument("Inconsistent producer identity");
    }
    return batch;
}

} // namespace

RecordBatch decodeRecordBatch(std::span<const std::uint8_t> bytes, std::int64_t expectedOffset) {
    try {
        BinaryReader reader(bytes);
        const auto batch = readHeader(reader, bytes, expectedOffset);
        auto maxTimestamp = batch.baseTimestamp;
        for (std::int32_t i = 0; i < batch.recordCount; ++i) {
            maxTimestamp = std::max(maxTimestamp, readRecord(reader, i, batch.baseTimestamp));
        }
        if (reader.remaining() != 0 || maxTimestamp != batch.maxTimestamp) {
            throw std::invalid_argument("Records do not match batch header");
        }
        return batch;
    } catch (const std::out_of_range &) {
        throw std::invalid_argument("Truncated record batch");
    }
}

} // namespace protocol
