#pragma once

#include "group_state_machine.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

namespace coordinator {

struct Protocol {
    std::string name;
    std::vector<std::uint8_t> metadata;
    bool operator==(const Protocol &) const = default;
};

struct Member {
    std::string id;
    std::int32_t sessionTimeoutMs;
    std::int32_t rebalanceTimeoutMs;
    std::vector<Protocol> protocols;
    std::function<void()> joined;
    std::vector<std::uint8_t> assignment{};
    std::function<void(const Member &)> synced{};
    std::chrono::steady_clock::time_point sessionDeadline{};

    void renewSession();
};

struct ConsumerGroup {
    GroupStateMachine lifecycle;
    std::int32_t generation = 0;
    std::vector<Member> members;
    std::string protocol;
    std::chrono::steady_clock::time_point deadline;

    [[nodiscard]] std::string selectProtocol(const Member &candidate) const;
    void checkDeadline();
    void beginRebalance(std::int32_t timeout);
    void completeRebalance();
    void completeSync();

  private:
    void notifySyncWaiters();
};

} // namespace coordinator
