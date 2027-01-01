#include "join_group.hpp"
#include "request_limits.hpp"

#include <algorithm>
#include <format>
#include <random>
#include <set>
#include <stdexcept>

namespace protocol {
namespace {

using coordinator::ConsumerGroup;
using coordinator::GroupState;
using coordinator::Member;

constexpr std::size_t maxGroups = 100;
constexpr std::size_t maxMembers = 100;
constexpr std::int16_t messageTooLarge = 10;
constexpr std::int16_t coordinatorNotAvailable = 15;
constexpr std::int16_t inconsistentProtocol = 23;
constexpr std::int16_t invalidGroupId = 24;
constexpr std::int16_t unknownMemberId = 25;
constexpr std::int16_t invalidSessionTimeout = 26;
constexpr std::int16_t rebalanceInProgress = 27;
constexpr std::int16_t invalidRequest = 42;
constexpr std::int16_t groupMaxSizeReached = 81;

void writeError(BinaryWriter &writer, std::int16_t error) {
    writer.writeInt32(0);
    writer.writeInt16(error);
    writer.writeInt32(-1);
    writer.writeNullableString("");
    writer.writeNullableString("");
    writer.writeNullableString("");
    writer.writeInt32(0);
}

std::string requiredString(BinaryReader &reader) {
    const auto value = reader.readNullableString();
    if (!value) {
        throw std::invalid_argument("Null JoinGroup string");
    }
    return std::string(*value);
}

std::string memberId() {
    std::random_device random;
    return std::format("{:08x}{:08x}{:08x}{:08x}", random(), random(), random(), random());
}

bool fitsGroup(const ConsumerGroup &group, const Member &candidate, std::size_t limit) {
    // The chosen protocol may change if members miss the rejoin deadline.
    // Budget one frame for the leader reply, including all offered protocol data.
    auto size = 24 + 2 * candidate.id.size();
    const auto account = [&](const Member &member) {
        size += 6 + member.id.size();
        for (const auto &protocol : member.protocols) {
            size += protocol.name.size() + protocol.metadata.size();
        }
    };
    account(candidate);
    for (const auto &member : group.members) {
        if (member.id != candidate.id) {
            account(member);
        }
    }
    return size <= limit;
}

void writeJoin(BinaryWriter &writer, const ConsumerGroup &group, const Member *recipient) {
    if (!recipient) {
        return writeError(writer, unknownMemberId);
    }
    const auto &id = recipient->id;
    const auto &leader = group.members.front().id;
    writer.writeInt32(0);
    writer.writeInt16(0);
    writer.writeInt32(group.generation);
    writer.writeNullableString(group.protocol);
    writer.writeNullableString(leader);
    writer.writeNullableString(id);
    writer.writeInt32(id == leader ? group.members.size() : 0);
    if (id == leader) {
        for (const auto &member : group.members) {
            const auto protocol =
                std::ranges::find(member.protocols, group.protocol, &coordinator::Protocol::name);
            writer.writeNullableString(member.id);
            writer.writeInt32(protocol->metadata.size());
            writer.writeBytes(protocol->metadata);
        }
    }
}

struct JoinRequest {
    std::string group;
    std::string type;
    Member member;
};

JoinRequest readJoin(BinaryReader &reader) {
    auto name = requiredString(reader);
    const auto session = reader.readInt32();
    const auto timeout = reader.readInt32();
    Member member{requiredString(reader), session, timeout, {}, {}};
    auto type = requiredString(reader);
    const auto count = reader.readInt32();
    checkEntryCount(count);
    for (int i = 0; i < count; ++i) {
        auto protocol = requiredString(reader);
        const auto size = reader.readInt32();
        if (size < 0) {
            throw std::invalid_argument("Negative JoinGroup metadata size");
        }
        const auto data = reader.readBytes(size);
        member.protocols.push_back({std::move(protocol), {data.begin(), data.end()}});
    }
    if (reader.remaining()) {
        throw std::invalid_argument("Invalid JoinGroup request");
    }
    return {std::move(name), std::move(type), std::move(member)};
}

std::int16_t validate(const JoinRequest &request) {
    const auto &member = request.member;
    if (!validGroupId(request.group)) {
        return invalidGroupId;
    }
    if (member.sessionTimeoutMs < 6000 || member.sessionTimeoutMs > 1800000) {
        return invalidSessionTimeout;
    }
    if (member.rebalanceTimeoutMs <= 0) {
        return invalidRequest;
    }
    if (request.type != "consumer" || member.protocols.empty()) {
        return inconsistentProtocol;
    }
    std::set<std::string_view> names;
    for (const auto &protocol : member.protocols) {
        if (protocol.name.empty() || !names.insert(protocol.name).second) {
            return invalidRequest;
        }
    }
    return 0;
}

} // namespace

void handleJoinGroup(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker,
                     network::PendingReply *pending) {
    auto request = readJoin(reader);
    if (const auto error = validate(request)) {
        return writeError(writer, error);
    }
    auto &member = request.member;
    const bool newMember = member.id.empty();
    auto found = broker.groups.find(request.group);
    if (newMember) {
        member.id = memberId();
    }
    if (found == broker.groups.end()) {
        if (!newMember) {
            return writeError(writer, unknownMemberId);
        }
        if (broker.groups.size() >= maxGroups) {
            return writeError(writer, coordinatorNotAvailable);
        }
        if (!fitsGroup({}, member, broker.maxFrameBytes)) {
            return writeError(writer, messageTooLarge);
        }
        found = broker.groups.try_emplace(request.group).first;
    }
    auto &group = found->second;
    group.checkDeadline();
    auto existing = std::ranges::find(group.members, member.id, &Member::id);
    if (!newMember && existing == group.members.end()) {
        return writeError(writer, unknownMemberId);
    }
    if (existing != group.members.end()) {
        if (existing->joined) {
            return writeError(writer, rebalanceInProgress);
        }
        const auto state = group.lifecycle.state();
        const bool stableFollower =
            state == GroupState::Stable && existing != group.members.begin();
        if ((state == GroupState::CompletingRebalance || stableFollower) &&
            existing->protocols == member.protocols) {
            existing->sessionTimeoutMs = member.sessionTimeoutMs;
            existing->rebalanceTimeoutMs = member.rebalanceTimeoutMs;
            existing->renewSession();
            return writeJoin(writer, group, &member);
        }
    }
    if (newMember && group.members.size() >= maxMembers) {
        return writeError(writer, groupMaxSizeReached);
    }
    if (!group.members.empty() && group.selectProtocol(member).empty()) {
        return writeError(writer, inconsistentProtocol);
    }
    if (!group.members.empty() && !fitsGroup(group, member, broker.maxFrameBytes)) {
        return writeError(writer, messageTooLarge);
    }

    const bool waiting = std::ranges::any_of(
        group.members, [&](const Member &other) { return other.id != member.id && !other.joined; });
    if (waiting && !pending) {
        throw std::logic_error("JoinGroup requires a deferred response");
    }
    group.beginRebalance(member.rebalanceTimeoutMs);
    if (waiting) {
        auto reply = std::make_shared<network::DeferredReply>();
        reply->deadline = group.deadline;
        reply->expire = [&group] { group.completeRebalance(); };
        member.joined = [reply, &group,
                         header = std::move(writer)](const Member *recipient) mutable {
            writeJoin(header, group, recipient);
            reply->bytes = std::move(header).takeBytes();
            if (reply->wake) {
                reply->wake();
            }
        };
        *pending = std::move(reply);
    } else {
        member.joined = [&writer, &group](const Member *recipient) {
            writeJoin(writer, group, recipient);
        };
    }
    if (existing == group.members.end()) {
        group.members.push_back(std::move(member));
    } else {
        *existing = std::move(member);
    }
    if (!waiting) {
        group.completeRebalance();
    }
}

} // namespace protocol
