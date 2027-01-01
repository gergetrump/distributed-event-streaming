#pragma once

#include "network/deferred_reply.hpp"

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t joinGroupKey = 11;
inline constexpr std::int16_t joinGroupVersion = 3;

void handleJoinGroup(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker,
                     network::PendingReply *pending);

} // namespace protocol
