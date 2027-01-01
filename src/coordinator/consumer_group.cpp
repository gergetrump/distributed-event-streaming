#include "consumer_group.hpp"

#include <algorithm>
#include <map>
#include <ranges>
#include <stdexcept>
#include <utility>

namespace coordinator {

void Member::renewSession() {
    sessionDeadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(sessionTimeoutMs);
}

std::string ConsumerGroup::selectProtocol(const Member &candidate) const {
    // Each member votes for its first choice supported by the entire group.
    std::map<std::string, std::size_t> votes;
    for (const auto &option : candidate.protocols) {
        votes.emplace(option.name, 0);
    }
    for (const auto &member : members) {
        if (member.id == candidate.id) {
            continue;
        }
        std::erase_if(votes, [&](const auto &entry) {
            return std::ranges::find(member.protocols, entry.first, &Protocol::name) ==
                   member.protocols.end();
        });
    }
    if (votes.empty()) {
        return {};
    }
    const auto vote = [&](const Member &member) {
        for (const auto &option : member.protocols) {
            if (auto found = votes.find(option.name); found != votes.end()) {
                ++found->second;
                return;
            }
        }
    };
    vote(candidate);
    for (const auto &member : members) {
        if (member.id != candidate.id) {
            vote(member);
        }
    }
    return std::ranges::max_element(votes, {}, [](const auto &entry) { return entry.second; })
        ->first;
}

void ConsumerGroup::beginRebalance(std::int32_t timeout) {
    if (lifecycle.state() == GroupState::PreparingRebalance) {
        return;
    }
    if (!lifecycle.tryTransition(GroupState::PreparingRebalance)) {
        throw std::logic_error("Cannot begin rebalance");
    }
    notifySyncWaiters();
    for (auto &member : members) {
        member.assignment.clear();
        timeout = std::max(timeout, member.rebalanceTimeoutMs);
    }
    deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout);
}

void ConsumerGroup::checkDeadline() {
    const auto now = std::chrono::steady_clock::now();
    // A member waiting for a JoinGroup or SyncGroup reply is still participating.
    const auto expired = std::erase_if(members, [now](const Member &member) {
        return !member.joined && !member.synced && now >= member.sessionDeadline;
    });
    if (expired) {
        rebalanceAfterRemoval();
    }
    if (now < deadline) {
        return;
    }
    if (lifecycle.state() == GroupState::CompletingRebalance) {
        beginRebalance(0);
    } else if (lifecycle.state() == GroupState::PreparingRebalance) {
        completeRebalance();
    }
}

bool ConsumerGroup::leave(std::string_view id) {
    checkDeadline();
    const auto member = std::ranges::find(members, id, &Member::id);
    if (member == members.end()) {
        return false;
    }
    if (member->joined) {
        member->joined(nullptr);
    }
    if (member->synced) {
        member->synced(nullptr);
    }
    members.erase(member);
    rebalanceAfterRemoval();
    return true;
}

void ConsumerGroup::rebalanceAfterRemoval() {
    beginRebalance(0);
    if (std::ranges::all_of(members,
                            [](const Member &member) { return member.joined != nullptr; })) {
        completeRebalance();
    }
}

void ConsumerGroup::completeRebalance() {
    // At the deadline only the members that rejoined participate in this generation.
    std::erase_if(members, [](const Member &member) { return !member.joined; });
    if (members.empty()) {
        if (!lifecycle.tryTransition(GroupState::Empty)) {
            throw std::logic_error("Cannot empty consumer group");
        }
        return;
    }
    if (!lifecycle.tryTransition(GroupState::CompletingRebalance)) {
        throw std::logic_error("Cannot complete rebalance");
    }
    const auto timeout =
        std::ranges::max(members | std::views::transform(&Member::rebalanceTimeoutMs));
    deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout);
    protocol = selectProtocol(members.front());
    generation = generation == INT32_MAX ? 1 : generation + 1;
    for (auto &member : members) {
        member.renewSession();
        auto notify = std::exchange(member.joined, {});
        notify(&member);
    }
}

void ConsumerGroup::completeSync() {
    if (!lifecycle.tryTransition(GroupState::Stable)) {
        throw std::logic_error("Cannot stabilize consumer group");
    }
    notifySyncWaiters();
}

void ConsumerGroup::notifySyncWaiters() {
    for (auto &member : members) {
        if (auto notify = std::exchange(member.synced, {})) {
            member.renewSession();
            notify(&member);
        }
    }
}

} // namespace coordinator
