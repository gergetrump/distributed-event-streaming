#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>

namespace protocol {

class BinaryReader {
  public:
    explicit BinaryReader(std::span<const std::uint8_t> bytes) : bytes_(bytes) {}

    [[nodiscard]] std::size_t remaining() const noexcept { return bytes_.size(); }

    std::int16_t readInt16() { return readInteger<std::int16_t>(); }
    std::int32_t readInt32() { return readInteger<std::int32_t>(); }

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
