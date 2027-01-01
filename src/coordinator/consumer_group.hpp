#pragma once

#include "group_state_machine.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

namespace coordinator {

struct Protocol {
    std::string name;
    std::vector<std::uint8_t> metadata;
    bool operator==(const Protocol &) const = default;
};

struct Member {
    // A null recipient means the member left while waiting for a reply.
    using Reply = std::function<void(const Member *)>;

    std::string id;
    std::int32_t sessionTimeoutMs;
    std::int32_t rebalanceTimeoutMs;
    std::vector<Protocol> protocols;
    Reply joined;
    std::vector<std::uint8_t> assignment{};
    Reply synced{};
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
    [[nodiscard]] bool leave(std::string_view id);
    void beginRebalance(std::int32_t timeout);
    void completeRebalance();
    void completeSync();

  private:
    void rebalanceAfterRemoval();
    void notifySyncWaiters();
};

} // namespace coordinator
