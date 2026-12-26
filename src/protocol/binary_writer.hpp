#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace protocol {

class BinaryWriter {
  public:
    [[nodiscard]] std::span<const std::uint8_t> data() const noexcept { return bytes_; }
    [[nodiscard]] std::size_t size() const noexcept { return bytes_.size(); }

    void writeInt16(std::int16_t value) { writeInteger(value); }
    void writeInt32(std::int32_t value) { writeInteger(value); }

    void writeUnsignedVarint(std::uint32_t value) {
        while (value >= 0x80) {
            bytes_.push_back(static_cast<std::uint8_t>((value & 0x7f) | 0x80));
            value >>= 7;
        }
        bytes_.push_back(static_cast<std::uint8_t>(value));
    }

    void writeNullableString(std::optional<std::string_view> value) {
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

    void writeEmptyTaggedFields() { writeUnsignedVarint(0); }

  private:
    template <typename T> void writeInteger(T value) {
        const auto bits = static_cast<std::uint32_t>(value);
        for (int shift = (sizeof(T) - 1) * 8; shift >= 0; shift -= 8) {
            bytes_.push_back(static_cast<std::uint8_t>(bits >> shift));
        }
    }

    std::vector<std::uint8_t> bytes_;
};

} // namespace protocol
