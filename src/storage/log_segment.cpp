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

constexpr std::size_t batchHeaderSize = 61;
constexpr std::size_t minBatchSize = batchHeaderSize + 7;

struct BatchHeader {
    std::size_t size;
    std::int32_t count;
};

BatchHeader scanHeader(std::span<const std::uint8_t> bytes, std::int64_t base,
                       std::int64_t endOffset, std::size_t maxSize) {
    if (bytes.size() < batchHeaderSize) {
        throw std::runtime_error("Incomplete stored batch header");
    }
    protocol::BinaryReader reader(bytes.first(batchHeaderSize));
    const auto offset = reader.readInt64();
    const auto length = reader.readInt32();
    if (offset != base || length < 0 || reader.readInt32() != 0 || reader.readByte() != 2) {
        throw std::runtime_error("Invalid stored batch header");
    }
    reader.readBytes(6); // CRC and attributes
    const auto lastDelta = reader.readInt32();
    reader.readBytes(30); // Timestamps and producer metadata
    const auto count = reader.readInt32();
    const auto size = 12 + static_cast<std::size_t>(length);
    if (size < minBatchSize || size > maxSize || count <= 0 || count > endOffset - base ||
        lastDelta != count - 1) {
        throw std::runtime_error("Invalid stored batch size or record count");
    }
    return {size, count};
}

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
                       std::size_t maxBatchBytes, Mode mode, std::size_t indexIntervalBytes,
                       ProducerState &producers)
    : path_(path), endOffset_(baseOffset), maxBatchBytes_(maxBatchBytes),
      index_(indexIntervalBytes) {
    if (baseOffset < 0) {
        throw std::invalid_argument("Negative log base offset");
    }
    int flags = mode == Mode::Sealed ? O_RDONLY : O_RDWR | O_APPEND;
    if (mode == Mode::Create) {
        flags |= O_CREAT | O_EXCL;
    }
    file_.emplace(path, flags);
    try {
        rebuildIndex(mode, producers);
    } catch (const std::exception &error) {
        throw std::runtime_error(path.string() + ": " + error.what());
    }
    if (mode == Mode::Sealed) {
        seal();
    }
}

void LogSegment::rebuildIndex(Mode mode, ProducerState &producers) {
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
        if (offset != endOffset_ || length < 0 || epoch != 0) {
            throw std::runtime_error("Invalid stored batch header");
        }
        const auto size = 12 + static_cast<std::size_t>(length);
        if (size > maxBatchBytes_ || (remaining >= 12 && size < minBatchSize)) {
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
        if (batch.producerId >= 0) {
            producers[batch.producerId] = {batch.baseSequence, batch.recordCount, endOffset_};
        }
        index_.add(endOffset_, fileSize_);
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
    index_.add(endOffset_, fileSize_);
    auto pending = bytes;
    while (!pending.empty()) {
        const auto n = ::write(fd, pending.data(), pending.size());
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n <= 0) {
            const int error = n < 0 ? errno : EIO;
            index_.rollback(fileSize_);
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
                                 std::vector<StoredBatch> &result, bool allowOversizedFirst) const {
    if (fileSize_ == 0 || offset >= endOffset_ || maxBytes == 0) {
        return maxBytes;
    }
    auto [base, position] = index_.lookup(offset);
    std::optional<FileDescriptor> reader;
    if (!file_) {
        reader.emplace(path_, O_RDONLY);
    }
    const auto fd = file_ ? file_->get() : reader->get();
    // Read small batches together instead of issuing a syscall per skipped header.
    std::array<std::uint8_t, 4096> buffer;
    std::span<std::uint8_t> window;
    while (position < fileSize_ && maxBytes > 0) {
        const auto remaining = static_cast<std::size_t>(fileSize_ - position);
        const bool canExceed = allowOversizedFirst && result.empty();
        if (!canExceed && maxBytes < minBatchSize) {
            return 0;
        }
        if (window.size() < batchHeaderSize) {
            const auto limit = canExceed ? buffer.size() : std::min(buffer.size(), maxBytes);
            window = std::span(buffer).first(std::min(remaining, limit));
            readFully(fd, position, window);
        }
        const auto [size, count] =
            scanHeader(window, base, endOffset_, std::min(maxBatchBytes_, remaining));
        const auto buffered = std::min(size, window.size());
        if (base + count > offset) {
            // Kafka allows an oversized first batch so the consumer can make progress.
            if (!canExceed && size > maxBytes) {
                return 0;
            }
            auto &batch = result.emplace_back(base, count, std::vector<std::uint8_t>(size));
            std::ranges::copy(window.first(buffered), batch.bytes.begin());
            readFully(fd, position + buffered, std::span(batch.bytes).subspan(buffered));
            maxBytes -= std::min(maxBytes, size);
        }
        window = window.subspan(buffered);
        position += size;
        base += count;
    }
    return maxBytes;
}

} // namespace storage
