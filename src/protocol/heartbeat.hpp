#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t heartbeatKey = 12;
inline constexpr std::int16_t heartbeatVersion = 2;

void handleHeartbeat(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker);

} // namespace protocol
