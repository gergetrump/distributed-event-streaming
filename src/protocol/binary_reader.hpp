#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

namespace protocol {

class BinaryReader {
  public:
    explicit BinaryReader(std::span<const std::uint8_t> bytes);

    [[nodiscard]] std::size_t remaining() const noexcept { return bytes_.size(); }

    bool readBool();
    std::uint8_t readByte();
    std::span<const std::uint8_t> readBytes(std::size_t size);
    std::int16_t readInt16();
    std::int32_t readInt32();
    std::int64_t readInt64();
    std::uint32_t readUnsignedVarint();
    std::int32_t readVarint();
    std::int64_t readVarlong();
    std::optional<std::string_view> readNullableString();
    std::string_view readCompactString();
    void skipTaggedFields();

  private:
    template <typename T> T readInteger();
    template <typename T> T readVarUint();
    std::string_view readStringBytes(std::size_t size);

    std::span<const std::uint8_t> bytes_;
};

} // namespace protocol
