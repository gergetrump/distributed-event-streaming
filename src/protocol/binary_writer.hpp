#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace protocol {

class BinaryWriter {
  public:
    [[nodiscard]] std::span<const std::uint8_t> data() const noexcept { return bytes_; }
    [[nodiscard]] std::size_t size() const noexcept { return bytes_.size(); }

    void writeBool(bool value);
    void writeInt16(std::int16_t value);
    void writeInt32(std::int32_t value);
    void writeUnsignedVarint(std::uint32_t value);
    void writeNullableString(std::optional<std::string_view> value);
    void writeEmptyTaggedFields();

  private:
    template <typename T> void writeInteger(T value);

    std::vector<std::uint8_t> bytes_;
};

} // namespace protocol
