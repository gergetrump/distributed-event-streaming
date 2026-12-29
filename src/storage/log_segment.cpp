#include "log_segment.hpp"
#include "protocol/binary_reader.hpp"
#include "protocol/binary_writer.hpp"
#include "protocol/record_batch.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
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

LogSegment::LogSegment(const std::filesystem::path &path, std::int64_t baseOffset,
                       std::size_t maxBatchBytes, Mode mode)
    : path_(path), endOffset_(baseOffset) {
    if (baseOffset < 0) {
        throw std::invalid_argument("Negative log base offset");
    }
    int flags = mode == Mode::Sealed ? O_RDONLY : O_RDWR | O_APPEND;
    if (mode == Mode::Create) {
        flags |= O_CREAT | O_EXCL;
    }
    file_.emplace(path, flags);
    try {
        rebuildIndex(maxBatchBytes, mode);
    } catch (const std::exception &error) {
        throw std::runtime_error(path.string() + ": " + error.what());
    }
    if (mode == Mode::Sealed) {
        seal();
    }
}

void LogSegment::rebuildIndex(std::size_t maxBatchBytes, Mode mode) {
    const auto fd = file_->get();
    struct stat status{};
    if (::fstat(fd, &status) != 0) {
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
        readFully(fd, fileSize_, std::span(prefix).first(std::min(remaining, prefix.size())));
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
        readFully(fd, fileSize_ + prefix.size(), std::span(bytes).subspan(prefix.size()));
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
    if (fileSize_ < status.st_size && mode == Mode::Sealed) {
        throw std::runtime_error("Incomplete batch in sealed segment");
    }
    if (fileSize_ < status.st_size && ::ftruncate(fd, fileSize_) != 0) {
        throw std::system_error(errno, std::generic_category(), "truncate incomplete batch");
    }
}

bool LogSegment::shouldRoll(std::size_t batchBytes, std::size_t limit) const noexcept {
    // A failed rollback must be recovered before this segment can be sealed.
    const auto size = static_cast<std::size_t>(fileSize_);
    return writable_ && size > 0 && (size >= limit || batchBytes > limit - size);
}

void LogSegment::append(std::span<const std::uint8_t> bytes, std::int32_t recordCount) {
    if (!file_ || !writable_) {
        throw std::system_error(EIO, std::generic_category(), "Segment is not writable");
    }
    const auto fd = file_->get();
    index_.push_back({endOffset_, recordCount, fileSize_, bytes.size()});
    auto pending = bytes;
    while (!pending.empty()) {
        const auto n = ::write(fd, pending.data(), pending.size());
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n <= 0) {
            const int error = n < 0 ? errno : EIO;
            index_.pop_back();
            if (pending.size() != bytes.size() && ::ftruncate(fd, fileSize_) != 0) {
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

std::size_t LogSegment::readInto(std::int64_t offset, std::size_t maxBytes,
                                 std::vector<StoredBatch> &result) const {
    auto entry = std::ranges::partition_point(index_, [offset](const Entry &batch) {
        return batch.baseOffset + batch.recordCount <= offset;
    });
    std::optional<FileDescriptor> reader;
    if (!file_) {
        reader.emplace(path_, O_RDONLY);
    }
    const auto fd = file_ ? file_->get() : reader->get();
    while (entry != index_.end() && maxBytes > 0) {
        // Kafka allows an oversized first batch so the consumer can make progress.
        if (!result.empty() && entry->size > maxBytes) {
            return 0;
        }
        auto &batch = result.emplace_back(entry->baseOffset, entry->recordCount,
                                          std::vector<std::uint8_t>(entry->size));
        readFully(fd, entry->position, batch.bytes);
        maxBytes -= std::min(maxBytes, entry->size);
        ++entry;
    }
    return maxBytes;
}

} // namespace storage
