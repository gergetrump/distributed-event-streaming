#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t createTopicsKey = 19;
inline constexpr std::int16_t createTopicsVersion = 4;

void handleCreateTopics(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker);

} // namespace protocol
