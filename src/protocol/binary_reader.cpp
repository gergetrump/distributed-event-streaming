#include "binary_reader.hpp"

#include <limits>
#include <stdexcept>
#include <type_traits>

namespace protocol {

BinaryReader::BinaryReader(std::span<const std::uint8_t> bytes) : bytes_(bytes) {}

template <typename T> T BinaryReader::readInteger() {
    if (remaining() < sizeof(T)) {
        throw std::out_of_range("Incomplete integer");
    }

    std::make_unsigned_t<T> value = 0;
    for (auto byte : bytes_.first(sizeof(T))) {
        value = (value << 8) | byte;
    }
    bytes_ = bytes_.subspan(sizeof(T));
    return static_cast<T>(value);
}

bool BinaryReader::readBool() {
    if (!bytes_.empty() && bytes_.front() > 1) {
        throw std::invalid_argument("Invalid boolean");
    }
    return readByte() != 0;
}

std::uint8_t BinaryReader::readByte() { return readInteger<std::uint8_t>(); }

std::span<const std::uint8_t> BinaryReader::readBytes(std::size_t size) {
    if (size > remaining()) {
        throw std::out_of_range("Incomplete byte sequence");
    }
    const auto result = bytes_.first(size);
    bytes_ = bytes_.subspan(size);
    return result;
}

std::int16_t BinaryReader::readInt16() { return readInteger<std::int16_t>(); }

std::int32_t BinaryReader::readInt32() { return readInteger<std::int32_t>(); }

std::int64_t BinaryReader::readInt64() { return readInteger<std::int64_t>(); }

template <typename T> T BinaryReader::readVarUint() {
    auto cursor = *this;
    T value = 0;
    for (unsigned shift = 0;; shift += 7) {
        const T byte = cursor.readByte();
        if (byte > (std::numeric_limits<T>::max() >> shift)) {
            throw std::invalid_argument("Variable-length integer overflow");
        }

        value |= (byte & 0x7f) << shift;
        if ((byte & 0x80) == 0) {
            bytes_ = cursor.bytes_;
            return value;
        }
    }
}

std::uint32_t BinaryReader::readUnsignedVarint() { return readVarUint<std::uint32_t>(); }

// Kafka ZigZag encodes 0, -1, 1, -2, ... as 0, 1, 2, 3, ...
std::int32_t BinaryReader::readVarint() {
    const auto value = readUnsignedVarint();
    return static_cast<std::int32_t>((value >> 1) ^ -(value & 1));
}

std::int64_t BinaryReader::readVarlong() {
    const auto value = readVarUint<std::uint64_t>();
    return static_cast<std::int64_t>((value >> 1) ^ -(value & 1));
}

std::optional<std::string_view> BinaryReader::readNullableString() {
    auto cursor = *this;
    const auto length = cursor.readInt16();
    if (length == -1) {
        bytes_ = cursor.bytes_;
        return std::nullopt;
    }
    if (length < -1) {
        throw std::invalid_argument("Invalid nullable string length");
    }

    const auto value = cursor.readStringBytes(length);
    bytes_ = cursor.bytes_;
    return value;
}

std::string_view BinaryReader::readCompactString() {
    auto cursor = *this;
    const auto length = cursor.readUnsignedVarint();
    if (length == 0 || length - 1 > INT16_MAX) {
        throw std::invalid_argument("Invalid compact string length");
    }
    const auto value = cursor.readStringBytes(length - 1);
    bytes_ = cursor.bytes_;
    return value;
}

std::string_view BinaryReader::readStringBytes(std::size_t size) {
    const auto bytes = readBytes(size);
    return {reinterpret_cast<const char *>(bytes.data()), size};
}

void BinaryReader::skipTaggedFields() {
    auto cursor = *this;
    const auto count = cursor.readUnsignedVarint();
    std::uint32_t previousTag = 0;
    for (std::uint32_t i = 0; i < count; ++i) {
        const auto tag = cursor.readUnsignedVarint();
        if (tag > INT32_MAX) {
            throw std::invalid_argument("Tag ID exceeds 31 bits");
        }
        if (i > 0 && tag <= previousTag) {
            throw std::invalid_argument("Tag IDs must be strictly increasing");
        }
        previousTag = tag;

        const auto size = cursor.readUnsignedVarint();
        if (size > cursor.remaining()) {
            throw std::out_of_range("Incomplete tagged field");
        }
        cursor.bytes_ = cursor.bytes_.subspan(size);
    }
    bytes_ = cursor.bytes_;
}

} // namespace protocol
