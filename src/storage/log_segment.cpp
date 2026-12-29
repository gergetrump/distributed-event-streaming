#include "log_segment.hpp"
#include "protocol/binary_reader.hpp"
#include "protocol/binary_writer.hpp"
#include "protocol/record_batch.hpp"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <format>
#include <stdexcept>
#include <system_error>

namespace storage {
namespace {

void readFully(int fd, std::int64_t position, std::span<std::uint8_t> bytes) {
    while (!bytes.empty()) {
        const auto n = ::pread(fd, bytes.data(), bytes.size(), position);
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n < 0) {
            throw std::system_error(errno, std::generic_category(), "read log segment");
        }
        if (n == 0) {
            throw std::runtime_error("Incomplete record batch");
        }
        bytes = bytes.subspan(n);
        position += n;
    }
}

} // namespace

LogSegment::LogSegment(const std::filesystem::path &directory, std::int64_t baseOffset,
                       std::size_t maxBatchBytes)
    : endOffset_(baseOffset) {
    if (baseOffset < 0) {
        throw std::invalid_argument("Negative log base offset");
    }
    std::filesystem::create_directories(directory);
    const auto path = directory / std::format("{:020}.log", baseOffset);
    fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (fd_ < 0) {
        throw std::system_error(errno, std::generic_category(), path.string());
    }
    try {
        if (::flock(fd_, LOCK_EX | LOCK_NB) != 0) {
            throw std::system_error(errno, std::generic_category(), "lock log segment");
        }
        rebuildIndex(maxBatchBytes);
    } catch (const std::exception &error) {
        ::close(fd_);
        throw std::runtime_error(path.string() + ": " + error.what());
    }
}

LogSegment::~LogSegment() { ::close(fd_); }

void LogSegment::rebuildIndex(std::size_t maxBatchBytes) {
    struct stat status{};
    if (::fstat(fd_, &status) != 0) {
        throw std::system_error(errno, std::generic_category(), "stat log segment");
    }
    if (!S_ISREG(status.st_mode)) {
        throw std::runtime_error("Expected a regular log file");
    }
    std::vector<std::uint8_t> bytes;
    while (fileSize_ < status.st_size) {
        const auto remaining = static_cast<std::size_t>(status.st_size - fileSize_);
        // Zero padding gives a lower bound for a partial length and preserves a zero epoch.
        std::array<std::uint8_t, 16> prefix{};
        readFully(fd_, fileSize_, std::span(prefix).first(std::min(remaining, prefix.size())));
        if (remaining < 8) {
            protocol::BinaryWriter expected;
            expected.writeInt64(endOffset_);
            if (!std::ranges::equal(std::span(prefix).first(remaining),
                                    expected.data().first(remaining))) {
                throw std::runtime_error("Invalid partial base offset");
            }
            break;
        }
        protocol::BinaryReader reader(prefix);
        const auto offset = reader.readInt64();
        const auto length = reader.readInt32();
        const auto epoch = reader.readInt32();
        // A v2 batch needs its 61-byte header and at least one 7-byte record.
        constexpr std::size_t minBatchSize = 61 + 7;
        if (offset != endOffset_ || length < 0 || epoch != 0) {
            throw std::runtime_error("Invalid stored batch header");
        }
        const auto size = 12 + static_cast<std::size_t>(length);
        if (size > maxBatchBytes || (remaining >= 12 && size < minBatchSize)) {
            throw std::runtime_error("Invalid stored batch size");
        }
        if (remaining < prefix.size()) {
            break;
        }
        bytes.resize(std::min(size, remaining));
        std::ranges::copy(prefix, bytes.begin());
        readFully(fd_, fileSize_ + prefix.size(), std::span(bytes).subspan(prefix.size()));
        if (size > remaining) {
            protocol::validateIncompleteBatch(bytes, size);
            break;
        }
        const auto batch = protocol::decodeRecordBatch(bytes, endOffset_);
        if (endOffset_ > INT64_MAX - batch.recordCount) {
            throw std::overflow_error("Partition offset overflow");
        }
        index_.push_back({endOffset_, batch.recordCount, fileSize_, size});
        fileSize_ += size;
        endOffset_ += batch.recordCount;
    }
    if (fileSize_ < status.st_size && ::ftruncate(fd_, fileSize_) != 0) {
        throw std::system_error(errno, std::generic_category(), "truncate incomplete batch");
    }
}

void LogSegment::append(std::span<const std::uint8_t> bytes, std::int32_t recordCount) {
    if (!writable_) {
        throw std::system_error(EIO, std::generic_category(), "Incomplete previous append");
    }
    index_.push_back({endOffset_, recordCount, fileSize_, bytes.size()});
    auto pending = bytes;
    while (!pending.empty()) {
        const auto n = ::write(fd_, pending.data(), pending.size());
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n <= 0) {
            const int error = n < 0 ? errno : EIO;
            index_.pop_back();
            if (pending.size() != bytes.size() && ::ftruncate(fd_, fileSize_) != 0) {
                writable_ = false;
                throw std::system_error(errno, std::generic_category(), "roll back partial append");
            }
            throw std::system_error(error, std::generic_category(), "append log segment");
        }
        pending = pending.subspan(n);
    }
    fileSize_ += bytes.size();
    endOffset_ += recordCount;
}

std::vector<StoredBatch> LogSegment::read(std::int64_t offset, std::size_t maxBytes) const {
    auto entry = std::ranges::partition_point(index_, [offset](const Entry &batch) {
        return batch.baseOffset + batch.recordCount <= offset;
    });
    std::vector<StoredBatch> result;
    while (entry != index_.end() && maxBytes > 0) {
        // Kafka allows an oversized first batch so the consumer can make progress.
        if (!result.empty() && entry->size > maxBytes) {
            break;
        }
        auto &batch = result.emplace_back(entry->baseOffset, entry->recordCount,
                                          std::vector<std::uint8_t>(entry->size));
        readFully(fd_, entry->position, batch.bytes);
        maxBytes -= std::min(maxBytes, entry->size);
        ++entry;
    }
    return result;
}

} // namespace storage
