#include "heartbeat.hpp"
#include "request_limits.hpp"

#include <algorithm>
#include <stdexcept>

namespace protocol {
namespace {

constexpr std::int16_t illegalGeneration = 22;
constexpr std::int16_t invalidGroupId = 24;
constexpr std::int16_t unknownMemberId = 25;
constexpr std::int16_t rebalanceInProgress = 27;

} // namespace

void handleHeartbeat(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker) {
    const auto name = reader.readNullableString();
    const auto generation = reader.readInt32();
    const auto id = reader.readNullableString();
    if (!name || !id || reader.remaining()) {
        throw std::invalid_argument("Invalid Heartbeat request");
    }
    writer.writeInt32(0);
    if (!validGroupId(*name)) {
        return writer.writeInt16(invalidGroupId);
    }
    auto found = broker.groups.find(*name);
    if (found == broker.groups.end()) {
        return writer.writeInt16(unknownMemberId);
    }
    auto &group = found->second;
    group.checkDeadline();
    auto member = std::ranges::find(group.members, *id, &coordinator::Member::id);
    if (member == group.members.end()) {
        return writer.writeInt16(unknownMemberId);
    }
    if (generation != group.generation) {
        return writer.writeInt16(illegalGeneration);
    }
    member->renewSession();
    const bool rejoining = group.lifecycle.state() == coordinator::GroupState::PreparingRebalance;
    writer.writeInt16(rejoining ? rebalanceInProgress : 0);
}

} // namespace protocol
