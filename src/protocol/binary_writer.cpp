#include "binary_writer.hpp"

#include <stdexcept>
#include <type_traits>

namespace protocol {

template <typename T> void BinaryWriter::writeInteger(T value) {
    const auto bits = static_cast<std::make_unsigned_t<T>>(value);
    for (int shift = (sizeof(T) - 1) * 8; shift >= 0; shift -= 8) {
        bytes_.push_back(static_cast<std::uint8_t>(bits >> shift));
    }
}

void BinaryWriter::writeBool(bool value) { bytes_.push_back(value); }

void BinaryWriter::writeByte(std::uint8_t value) { bytes_.push_back(value); }

void BinaryWriter::writeBytes(std::span<const std::uint8_t> bytes) {
    bytes_.insert(bytes_.end(), bytes.begin(), bytes.end());
}

void BinaryWriter::writeInt16(std::int16_t value) { writeInteger(value); }

void BinaryWriter::writeInt32(std::int32_t value) { writeInteger(value); }

void BinaryWriter::writeInt64(std::int64_t value) { writeInteger(value); }

void BinaryWriter::writeUnsignedVarint(std::uint32_t value) {
    while (value >= 0x80) {
        bytes_.push_back(static_cast<std::uint8_t>((value & 0x7f) | 0x80));
        value >>= 7;
    }
    bytes_.push_back(static_cast<std::uint8_t>(value));
}

void BinaryWriter::writeNullableString(std::optional<std::string_view> value) {
    if (!value) {
        writeInt16(-1);
        return;
    }
    if (value->size() > INT16_MAX) {
        throw std::length_error("Nullable string exceeds 32767 bytes");
    }

    writeInt16(static_cast<std::int16_t>(value->size()));
    bytes_.insert(bytes_.end(), value->begin(), value->end());
}

void BinaryWriter::writeEmptyTaggedFields() { writeUnsignedVarint(0); }

} // namespace protocol
