#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

namespace network {

// Only the broker worker touches this state. The network thread waits for a wakeup or deadline.
struct DeferredReply {
    std::chrono::steady_clock::time_point deadline;
    std::function<void()> expire;
    std::function<void()> wake;
    std::vector<std::uint8_t> bytes;
};

using PendingReply = std::shared_ptr<DeferredReply>;

} // namespace network
