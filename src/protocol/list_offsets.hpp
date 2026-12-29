#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t listOffsetsKey = 2;
inline constexpr std::int16_t listOffsetsVersion = 2;

void handleListOffsets(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker);

} // namespace protocol
