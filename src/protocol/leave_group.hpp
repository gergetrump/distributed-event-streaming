#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t leaveGroupKey = 13;
inline constexpr std::int16_t leaveGroupMinVersion = 1;
inline constexpr std::int16_t leaveGroupMaxVersion = 2;

void handleLeaveGroup(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker);

} // namespace protocol
