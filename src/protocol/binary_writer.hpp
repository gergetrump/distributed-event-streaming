#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace protocol {

class BinaryWriter {
  public:
    [[nodiscard]] std::span<const std::uint8_t> data() const noexcept { return bytes_; }
    [[nodiscard]] std::size_t size() const noexcept { return bytes_.size(); }

    void writeInt16(std::int16_t value) { writeInteger(value); }
    void writeInt32(std::int32_t value) { writeInteger(value); }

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
