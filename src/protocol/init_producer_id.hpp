#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t initProducerIdKey = 22;
inline constexpr std::int16_t initProducerIdVersion = 1;

void handleInitProducerId(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker);

} // namespace protocol
