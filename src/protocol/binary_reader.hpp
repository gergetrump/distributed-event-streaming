#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>

namespace protocol {

class BinaryReader {
  public:
    explicit BinaryReader(std::span<const std::uint8_t> bytes) : bytes_(bytes) {}

    [[nodiscard]] std::size_t remaining() const noexcept { return bytes_.size(); }

    std::int16_t readInt16() { return readInteger<std::int16_t>(); }
    std::int32_t readInt32() { return readInteger<std::int32_t>(); }

    std::uint32_t readUnsignedVarint() {
        auto cursor = *this;
        std::uint32_t value = 0;
        for (unsigned shift = 0;; shift += 7) {
            const std::uint32_t byte = cursor.readInteger<std::uint8_t>();
            if (shift == 28 && byte > 0x0f) {
                throw std::invalid_argument("Unsigned varint exceeds 32 bits");
            }

            value |= (byte & 0x7f) << shift;
            if ((byte & 0x80) == 0) {
                bytes_ = cursor.bytes_;
                return value;
            }
        }
    }

    std::optional<std::string_view> readNullableString() {
        auto cursor = *this;
        const auto length = cursor.readInt16();
        if (length == -1) {
            bytes_ = cursor.bytes_;
            return std::nullopt;
        }
        if (length < -1) {
            throw std::invalid_argument("Invalid nullable string length");
        }

        const auto size = static_cast<std::size_t>(length);
        if (size > cursor.remaining()) {
            throw std::out_of_range("Incomplete nullable string");
        }
        const auto *data = reinterpret_cast<const char *>(cursor.bytes_.data());
        bytes_ = cursor.bytes_.subspan(size);
        return std::string_view(data, size);
    }

    void skipTaggedFields() {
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

  private:
    template <typename T> T readInteger() {
        if (remaining() < sizeof(T)) {
            throw std::out_of_range("Incomplete integer");
        }

        std::uint32_t value = 0;
        for (auto byte : bytes_.first(sizeof(T))) {
            value = (value << 8) | byte;
        }
        bytes_ = bytes_.subspan(sizeof(T));
        return static_cast<T>(value);
    }

    std::span<const std::uint8_t> bytes_;
};

} // namespace protocol
