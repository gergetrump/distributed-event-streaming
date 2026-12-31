#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

namespace protocol {

class BinaryWriter {
  public:
    [[nodiscard]] std::span<const std::uint8_t> data() const noexcept { return bytes_; }
    [[nodiscard]] std::size_t size() const noexcept { return bytes_.size(); }
    [[nodiscard]] std::vector<std::uint8_t> takeBytes() && { return std::move(bytes_); }

    void writeBool(bool value);
    void writeByte(std::uint8_t value);
    void writeBytes(std::span<const std::uint8_t> bytes);
    void writeInt16(std::int16_t value);
    void writeInt32(std::int32_t value);
    void writeInt64(std::int64_t value);
    void writeUnsignedVarint(std::uint32_t value);
    void writeNullableString(std::optional<std::string_view> value);
    void writeEmptyTaggedFields();

  private:
    template <typename T> void writeInteger(T value);

    std::vector<std::uint8_t> bytes_;
};

} // namespace protocol
