#pragma once

#include <cstdint>
#include <stdexcept>
#include <string_view>

namespace protocol {

inline constexpr std::int32_t maxRequestEntries = 100;

inline void checkEntryCount(std::int32_t count, std::int32_t remaining = maxRequestEntries) {
    if (count < 0) {
        throw std::invalid_argument("Negative request entry count");
    }
    if (count > remaining) {
        throw std::out_of_range("Request entry limit exceeded");
    }
}

inline bool validGroupId(std::string_view group) { return !group.empty() && group.size() <= 255; }

} // namespace protocol
