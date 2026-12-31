#pragma once

#include "metadata.hpp"

namespace protocol {

inline constexpr std::int16_t findCoordinatorKey = 10;
inline constexpr std::int16_t findCoordinatorVersion = 2;

void handleFindCoordinator(BinaryReader &reader, BinaryWriter &writer,
                           const BrokerMetadata &broker);

} // namespace protocol
