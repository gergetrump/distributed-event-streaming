#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t produceKey = 0;
inline constexpr std::int16_t produceVersion = 7;

// Returns false when the producer requested no acknowledgement.
bool handleProduce(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker);

} // namespace protocol
