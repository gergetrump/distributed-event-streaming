#pragma once

#include "binary_reader.hpp"

#include <cstdint>
#include <optional>
#include <string_view>

namespace protocol {

struct RequestHeader {
    std::int16_t apiKey;
    std::int16_t apiVersion;
    std::int32_t correlationId;
    std::optional<std::string_view> clientId = std::nullopt;

    [[nodiscard]] bool isFlexible() const;
};

RequestHeader decodeRequestHeaderPrefix(BinaryReader &reader);

// The client ID borrows the request buffer. Failed reads leave the reader unchanged.
RequestHeader decodeRequestHeader(BinaryReader &reader);

} // namespace protocol
