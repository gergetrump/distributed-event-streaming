#pragma once

#include "binary_reader.hpp"

#include <cstdint>
#include <stdexcept>

namespace protocol {

struct RequestHeader {
    std::int16_t apiKey;
    std::int16_t apiVersion;
    std::int32_t correlationId;
};

inline RequestHeader decodeRequestHeaderPrefix(BinaryReader &reader) {
    constexpr auto prefixSize = 8;
    if (reader.remaining() < prefixSize) {
        throw std::out_of_range("Incomplete request header prefix");
    }

    return RequestHeader{
        .apiKey = reader.readInt16(),
        .apiVersion = reader.readInt16(),
        .correlationId = reader.readInt32(),
    };
}

} // namespace protocol
