#include "leave_group.hpp"
#include "request_limits.hpp"

#include <stdexcept>

namespace protocol {
namespace {

constexpr std::int16_t invalidGroupId = 24;
constexpr std::int16_t unknownMemberId = 25;

} // namespace

void handleLeaveGroup(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker) {
    const auto name = reader.readNullableString();
    const auto id = reader.readNullableString();
    if (!name || !id || reader.remaining()) {
        throw std::invalid_argument("Invalid LeaveGroup request");
    }
    writer.writeInt32(0);
    if (!validGroupId(*name)) {
        return writer.writeInt16(invalidGroupId);
    }
    const auto found = broker.groups.find(*name);
    if (found == broker.groups.end() || !found->second.leave(*id)) {
        return writer.writeInt16(unknownMemberId);
    }
    if (found->second.members.empty()) {
        broker.groups.erase(found);
    }
    writer.writeInt16(0);
}

} // namespace protocol
