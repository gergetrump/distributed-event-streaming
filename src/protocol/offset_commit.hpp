#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t offsetCommitKey = 8;
inline constexpr std::int16_t offsetCommitVersion = 5;

void handleOffsetCommit(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker);

} // namespace protocol
