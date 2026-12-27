#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t fetchKey = 1;
inline constexpr std::int16_t fetchVersion = 4;

void handleFetch(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker);

} // namespace protocol
