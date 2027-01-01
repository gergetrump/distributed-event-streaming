#include "consumer_group.hpp"

#include <algorithm>
#include <map>
#include <stdexcept>
#include <utility>

namespace coordinator {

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
    for (const auto &member : members) {
        timeout = std::max(timeout, member.rebalanceTimeoutMs);
    }
    deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout);
}

void ConsumerGroup::completeRebalance() {
    // At the deadline only the members that rejoined participate in this generation.
    std::erase_if(members, [](const Member &member) { return !member.joined; });
    if (members.empty() || !lifecycle.tryTransition(GroupState::CompletingRebalance)) {
        throw std::logic_error("Cannot complete rebalance");
    }
    protocol = selectProtocol(members.front());
    generation = generation == INT32_MAX ? 1 : generation + 1;
    for (auto &member : members) {
        auto notify = std::exchange(member.joined, {});
        notify();
    }
}

} // namespace coordinator
