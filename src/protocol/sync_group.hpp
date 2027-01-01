#pragma once

#include "metadata.hpp"
#include "network/deferred_reply.hpp"

namespace protocol {

inline constexpr std::int16_t syncGroupKey = 14;
inline constexpr std::int16_t syncGroupVersion = 2;

void handleSyncGroup(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker,
                     network::PendingReply *pending);

} // namespace protocol
