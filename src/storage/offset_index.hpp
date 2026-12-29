#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <stdexcept>
#include <vector>

namespace storage {

class OffsetIndex {
  public:
    struct Entry {
        std::int64_t baseOffset;
        std::int64_t position;
    };

    explicit OffsetIndex(std::size_t intervalBytes) : intervalBytes_(intervalBytes) {
        if (intervalBytes == 0) {
            throw std::invalid_argument("Index interval must be positive");
        }
    }

    void add(std::int64_t offset, std::int64_t position) {
        if (entries_.empty() ||
            static_cast<std::size_t>(position - entries_.back().position) >= intervalBytes_) {
            entries_.push_back({offset, position});
        }
    }

    void rollback(std::int64_t position) noexcept {
        if (!entries_.empty() && entries_.back().position == position) {
            entries_.pop_back();
        }
    }

    [[nodiscard]] Entry lookup(std::int64_t offset) const {
        if (entries_.empty()) {
            throw std::out_of_range("Empty offset index");
        }
        const auto next = std::ranges::upper_bound(entries_, offset, {}, &Entry::baseOffset);
        // A fetch that started in an earlier segment continues at our first batch.
        return next == entries_.begin() ? entries_.front() : *std::prev(next);
    }

  private:
    std::size_t intervalBytes_;
    std::vector<Entry> entries_;
};

} // namespace storage
