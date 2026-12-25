#pragma once

#include <cstddef>
#include <cstdint>

namespace network {

// Kafka lengths are signed. A high bit set in the decoded header means a negative size.
constexpr bool validFrameSize(std::uint32_t size, std::size_t limit) {
    return size > 0 && size <= INT32_MAX && size <= limit;
}

} // namespace network
