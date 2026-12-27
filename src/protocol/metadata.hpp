#pragma once

#include "binary_reader.hpp"
#include "binary_writer.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <set>
#include <string>
#include <string_view>

namespace protocol {

inline constexpr std::int16_t metadataKey = 3;
inline constexpr std::int16_t metadataVersion = 7;

struct BrokerMetadata {
    std::uint16_t port;
    std::set<std::string, std::less<>> topics;
    std::size_t maxFrameBytes = INT32_MAX;
};

bool validTopicName(std::string_view name);
void handleMetadata(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker);

} // namespace protocol
