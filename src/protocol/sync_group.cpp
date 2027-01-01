#include "sync_group.hpp"
#include "request_limits.hpp"

#include <algorithm>
#include <map>
#include <memory>
#include <span>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace protocol {
namespace {

using coordinator::GroupState;
using coordinator::Member;
using Bytes = std::span<const std::uint8_t>;

constexpr std::int16_t illegalGeneration = 22;
constexpr std::int16_t invalidGroupId = 24;
constexpr std::int16_t unknownMemberId = 25;
constexpr std::int16_t rebalanceInProgress = 27;
constexpr std::int16_t invalidRequest = 42;

void writeSync(BinaryWriter &writer, std::int16_t error, Bytes assignment = {}) {
    writer.writeInt32(0);
    writer.writeInt16(error);
    writer.writeInt32(assignment.size());
    writer.writeBytes(assignment);
}

std::string_view requiredString(BinaryReader &reader) {
    auto value = reader.readNullableString();
    if (!value) {
        throw std::invalid_argument("Null SyncGroup string");
    }
    return *value;
}

void waitForLeader(coordinator::ConsumerGroup &group, Member &member, BinaryWriter &writer,
                   network::PendingReply *pending) {
    if (!pending) {
        throw std::logic_error("SyncGroup requires a deferred response");
    }
    auto reply = std::make_shared<network::DeferredReply>();
    reply->deadline = group.deadline;
    reply->expire = [&group] { group.beginRebalance(0); };
    member.synced = [reply, &group, header = std::move(writer)](const Member *recipient) mutable {
        if (!recipient) {
            writeSync(header, unknownMemberId);
        } else if (group.lifecycle.state() == GroupState::Stable) {
            writeSync(header, 0, recipient->assignment);
        } else {
            writeSync(header, rebalanceInProgress);
        }
        reply->bytes = std::move(header).takeBytes();
        if (reply->wake) {
            reply->wake();
        }
    };
    *pending = std::move(reply);
}

} // namespace

void handleSyncGroup(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker,
                     network::PendingReply *pending) {
    const auto name = requiredString(reader);
    const auto generation = reader.readInt32();
    const auto id = requiredString(reader);
    const auto count = reader.readInt32();
    checkEntryCount(count);
    std::map<std::string_view, Bytes> assignments;
    for (int i = 0; i < count; ++i) {
        const auto target = requiredString(reader);
        const auto size = reader.readInt32();
        if (size < 0) {
            throw std::invalid_argument("Negative assignment size");
        }
        assignments.emplace(target, reader.readBytes(size));
    }
    if (reader.remaining()) {
        throw std::invalid_argument("Trailing SyncGroup bytes");
    }
    if (!validGroupId(name)) {
        return writeSync(writer, invalidGroupId);
    }
    const auto found = broker.groups.find(name);
    if (found == broker.groups.end()) {
        return writeSync(writer, unknownMemberId);
    }
    auto &group = found->second;
    group.checkDeadline();
    auto member = std::ranges::find(group.members, id, &Member::id);
    if (member == group.members.end()) {
        return writeSync(writer, unknownMemberId);
    }
    if (generation != group.generation) {
        return writeSync(writer, illegalGeneration);
    }
    const bool leader = member == group.members.begin();
    if (!leader && count != 0) {
        return writeSync(writer, invalidRequest);
    }
    if (assignments.size() != static_cast<std::size_t>(count)) {
        return writeSync(writer, invalidRequest);
    }
    for (const auto &[target, data] : assignments) {
        if (std::ranges::find(group.members, target, &Member::id) == group.members.end()) {
            return writeSync(writer, unknownMemberId);
        }
    }
    if (group.lifecycle.state() == GroupState::Stable) {
        member->renewSession();
        return writeSync(writer, 0, member->assignment);
    }
    if (group.lifecycle.state() != GroupState::CompletingRebalance || member->synced) {
        return writeSync(writer, rebalanceInProgress);
    }
    if (!leader) {
        return waitForLeader(group, *member, writer, pending);
    }
    // Kafka gives members omitted by the leader an empty assignment.
    for (auto &recipient : group.members) {
        const auto it = assignments.find(recipient.id);
        if (it == assignments.end()) {
            recipient.assignment.clear();
        } else {
            recipient.assignment.assign(it->second.begin(), it->second.end());
        }
    }
    member->renewSession();
    group.completeSync();
    writeSync(writer, 0, member->assignment);
}

} // namespace protocol
