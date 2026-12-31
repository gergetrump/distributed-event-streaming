#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t offsetFetchKey = 9;
inline constexpr std::int16_t offsetFetchVersion = 4;

void handleOffsetFetch(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker);

} // namespace protocol
