#include "partition_log.hpp"
#include "protocol/binary_writer.hpp"

#include <sys/file.h>

#include <algorithm>
#include <cerrno>
#include <format>
#include <stdexcept>
#include <system_error>

namespace storage {

PartitionLog::PartitionLog(const std::filesystem::path &directory, std::size_t maxBatchBytes,
                           std::int64_t baseOffset, std::size_t segmentBytes,
                           std::size_t indexIntervalBytes)
    : startOffset_(baseOffset), maxBatchBytes_(maxBatchBytes), directory_(directory),
      segmentBytes_(segmentBytes), indexIntervalBytes_(indexIntervalBytes) {
    if (segmentBytes == 0) {
        throw std::invalid_argument("Segment size must be positive");
    }
    std::filesystem::create_directories(directory_);
    directoryLock_.emplace(directory_, O_RDONLY | O_DIRECTORY);
    if (::flock(directoryLock_->get(), LOCK_EX | LOCK_NB) != 0) {
        throw std::system_error(errno, std::generic_category(), directory_.string());
    }
    std::vector<std::filesystem::path> paths;
    for (const auto &entry : std::filesystem::directory_iterator(directory_)) {
        if (entry.path().extension() == ".log") {
            paths.push_back(entry.path());
        }
    }
    std::ranges::sort(paths);
    if (paths.empty()) {
        createSegment(baseOffset);
    }
    auto next = baseOffset;
    for (const auto &path : paths) {
        if (path.filename() != std::format("{:020}.log", next)) {
            throw std::runtime_error("Unexpected segment offset: " + path.string());
        }
        const auto mode =
            path == paths.back() ? LogSegment::Mode::Active : LogSegment::Mode::Sealed;
        segments_.emplace_back(path, next, maxBatchBytes_, mode, indexIntervalBytes_);
        next = endOffset();
    }
}

void PartitionLog::createSegment(std::int64_t offset) {
    const auto path = directory_ / std::format("{:020}.log", offset);
    segments_.emplace_back(path, offset, maxBatchBytes_, LogSegment::Mode::Create,
                           indexIntervalBytes_);
}

std::int64_t PartitionLog::endOffset() const noexcept { return segments_.back().endOffset(); }

std::int64_t PartitionLog::append(std::span<const std::uint8_t> bytes, std::int32_t recordCount) {
    if (bytes.size() > maxBatchBytes_) {
        throw std::length_error("Batch exceeds the partition size limit");
    }
    if (bytes.size() < 16 || recordCount <= 0) {
        throw std::invalid_argument("A batch must contain at least one record");
    }
    const auto offset = endOffset();
    if (offset > INT64_MAX - recordCount) {
        throw std::overflow_error("Partition offset overflow");
    }

    // The base offset and leader epoch precede the CRC-protected portion of a v2 batch.
    protocol::BinaryWriter stored;
    stored.writeInt64(offset);
    stored.writeInt32(bytes.size() - 12);
    stored.writeInt32(0);
    stored.writeBytes(bytes.subspan(16));
    auto &active = segments_.back();
    if (active.shouldRoll(bytes.size(), segmentBytes_)) {
        createSegment(offset);
        active.seal();
    }
    segments_.back().append(stored.data(), recordCount);
    return offset;
}

std::vector<StoredBatch> PartitionLog::read(std::int64_t offset, std::size_t maxBytes) const {
    if (offset < startOffset_ || offset > endOffset()) {
        throw std::out_of_range("Offset outside the partition log");
    }
    auto segment = std::ranges::partition_point(
        segments_, [offset](const LogSegment &segment) { return segment.endOffset() <= offset; });
    std::vector<StoredBatch> result;
    while (segment != segments_.end() && maxBytes > 0) {
        maxBytes = segment->readInto(offset, maxBytes, result);
        ++segment;
    }
    return result;
}

} // namespace storage
