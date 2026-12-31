#include "record_batch.hpp"
#include "binary_reader.hpp"
#include "binary_writer.hpp"

#include <crc32c/crc32c.h>

#include <algorithm>
#include <chrono>
#include <stdexcept>

namespace protocol {
namespace {

std::span<const std::uint8_t> readNullableBytes(BinaryReader &reader) {
    const auto length = reader.readVarint();
    if (length < -1) {
        throw std::invalid_argument("Invalid nullable record field length");
    }
    return length < 0 ? std::span<const std::uint8_t>{} : reader.readBytes(length);
}

std::size_t readRecordLength(BinaryReader &reader) {
    const auto length = reader.readVarint();
    if (length < 6) {
        throw std::invalid_argument("Invalid record length");
    }
    return length;
}

std::int64_t readRecord(std::span<const std::uint8_t> bytes, std::int32_t index,
                        std::int64_t baseTimestamp, RecordView *fields = nullptr) {
    BinaryReader record(bytes);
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
    const auto key = readNullableBytes(record);
    const auto value = readNullableBytes(record);
    if (fields) {
        *fields = {key, value};
    }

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
        readNullableBytes(record);
    }
    if (record.remaining() != 0) {
        throw std::invalid_argument("Trailing bytes in record");
    }
    return baseTimestamp + delta;
}

void checkHeader(BinaryReader &reader, std::span<const std::uint8_t> bytes,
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
}

RecordBatch readMetadata(BinaryReader &reader) {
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

RecordBatch decodeBatch(std::span<const std::uint8_t> bytes, std::int64_t expectedOffset,
                        RecordView *fields) {
    try {
        BinaryReader reader(bytes);
        checkHeader(reader, bytes, expectedOffset);
        const auto batch = readMetadata(reader);
        if (fields && batch.recordCount != 1) {
            throw std::invalid_argument("Expected a single record");
        }
        auto maxTimestamp = batch.baseTimestamp;
        for (std::int32_t i = 0; i < batch.recordCount; ++i) {
            const auto record = reader.readBytes(readRecordLength(reader));
            maxTimestamp =
                std::max(maxTimestamp, readRecord(record, i, batch.baseTimestamp, fields));
        }
        if (reader.remaining() != 0 || maxTimestamp != batch.maxTimestamp) {
            throw std::invalid_argument("Records do not match batch header");
        }
        return batch;
    } catch (const std::out_of_range &) {
        throw std::invalid_argument("Truncated record batch");
    }
}

} // namespace

void validateIncompleteBatch(std::span<const std::uint8_t> bytes, std::size_t declaredSize) {
    if (bytes.size() >= declaredSize) {
        throw std::invalid_argument("Expected an incomplete batch");
    }
    const auto missing = declaredSize - bytes.size();
    BinaryReader reader(bytes);
    RecordBatch batch{};
    try {
        reader.readBytes(16); // The segment checked the offset, size and leader epoch.
        if (reader.readByte() != 2) {
            throw std::invalid_argument("Expected record batch format v2");
        }
        reader.readInt32(); // The checksum requires the full batch.
        batch = readMetadata(reader);
    } catch (const std::out_of_range &) {
        return;
    }

    // The size field is outside the checksum. An inflated size can hide a complete batch.
    constexpr std::size_t minRecordBytes = 7; // Length prefix and six one-byte fields.
    if (static_cast<std::size_t>(batch.recordCount) >
        (reader.remaining() + missing) / minRecordBytes) {
        throw std::invalid_argument("Too many records for declared batch size");
    }
    for (std::int32_t i = 0; i < batch.recordCount; ++i) {
        std::size_t length;
        try {
            length = readRecordLength(reader);
        } catch (const std::out_of_range &) {
            return;
        }
        const auto available = reader.remaining() + missing;
        const auto following = static_cast<std::size_t>(batch.recordCount - i - 1);
        if (length > available || (available - length) / minRecordBytes < following ||
            (following == 0 && length != available)) {
            throw std::invalid_argument("Record length conflicts with batch size");
        }
        if (length > reader.remaining()) {
            return;
        }
        try {
            readRecord(reader.readBytes(length), i, batch.baseTimestamp);
        } catch (const std::out_of_range &) {
            throw std::invalid_argument("Malformed record in incomplete batch");
        }
    }
}

RecordBatch decodeRecordBatch(std::span<const std::uint8_t> bytes, std::int64_t expectedOffset) {
    return decodeBatch(bytes, expectedOffset, nullptr);
}

RecordView decodeSingleRecordBatch(std::span<const std::uint8_t> bytes,
                                   std::int64_t expectedOffset) {
    RecordView fields;
    decodeBatch(bytes, expectedOffset, &fields);
    return fields;
}

std::vector<std::uint8_t> encodeSingleRecordBatch(RecordView record) {
    // All lengths are nonnegative, so their ZigZag encoding is twice the length.
    constexpr std::size_t maxPayload = INT32_MAX - 80;
    if (record.key.size() > maxPayload || record.value.size() > maxPayload - record.key.size()) {
        throw std::length_error("Record too large");
    }
    BinaryWriter body;
    body.writeByte(0);           // attributes
    body.writeUnsignedVarint(0); // timestamp delta
    body.writeUnsignedVarint(0); // offset delta
    body.writeUnsignedVarint(record.key.size() * 2);
    body.writeBytes(record.key);
    body.writeUnsignedVarint(record.value.size() * 2);
    body.writeBytes(record.value);
    body.writeUnsignedVarint(0); // headers

    using namespace std::chrono;
    const auto now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    BinaryWriter covered;
    covered.writeInt16(0); // attributes
    covered.writeInt32(0); // last offset delta
    covered.writeInt64(now);
    covered.writeInt64(now);
    covered.writeInt64(-1); // producer ID
    covered.writeInt16(-1); // producer epoch
    covered.writeInt32(-1); // base sequence
    covered.writeInt32(1);  // record count
    covered.writeUnsignedVarint(body.size() * 2);
    covered.writeBytes(body.data());

    BinaryWriter batch;
    batch.writeInt64(0);
    batch.writeInt32(9 + covered.size()); // leader epoch, magic, CRC and payload
    batch.writeInt32(0);
    batch.writeByte(2); // magic
    batch.writeInt32(crc32c::Crc32c(covered.data().data(), covered.size()));
    batch.writeBytes(covered.data());
    return std::move(batch).takeBytes();
}

} // namespace protocol
