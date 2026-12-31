#include "partition_log.hpp"
#include "protocol/binary_writer.hpp"

#include <sys/file.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <format>
#include <stdexcept>
#include <system_error>

namespace storage {

PartitionLog::PartitionLog(const std::filesystem::path &directory, LogConfig config)
    : startOffset_(config.baseOffset), directory_(directory), config_(config) {
    if (config.segmentBytes == 0) {
        throw std::invalid_argument("Segment size must be positive");
    }
    if (config.retentionBytes == 0) {
        throw std::invalid_argument("Retention size must be positive");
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
        if (std::filesystem::exists(directory_ / producerSnapshot)) {
            throw std::runtime_error("Producer snapshot without log segments");
        }
        createSegment(startOffset_);
        return;
    }

    const auto first = paths.front().stem().string();
    const auto [end, error] =
        std::from_chars(first.data(), first.data() + first.size(), startOffset_);
    if (error != std::errc{} || end != first.data() + first.size() ||
        startOffset_ < config.baseOffset) {
        throw std::runtime_error("Invalid first segment offset: " + paths.front().string());
    }
    auto next = startOffset_;
    for (const auto &path : paths) {
        if (path.filename() != std::format("{:020}.log", next)) {
            throw std::runtime_error("Unexpected segment offset: " + path.string());
        }
        const auto mode =
            path == paths.back() ? LogSegment::Mode::Active : LogSegment::Mode::Sealed;
        segments_.emplace_back(path, next, config.maxBatchBytes, mode, config.indexIntervalBytes,
                               producers_);
        totalBytes_ += segments_.back().sizeBytes();
        next = endOffset();
    }
    restoreProducers(directory_, producers_, startOffset_, endOffset());
    if (!producers_.empty() && producers_.rbegin()->first >= config.producerIdLimit) {
        throw std::runtime_error("Recovered producer ID exceeds reservations in " +
                                 directory_.string());
    }
    applyRetention();
}

void PartitionLog::createSegment(std::int64_t offset) {
    const auto path = directory_ / std::format("{:020}.log", offset);
    segments_.emplace_back(path, offset, config_.maxBatchBytes, LogSegment::Mode::Create,
                           config_.indexIntervalBytes, producers_);
}

void PartitionLog::applyRetention() {
    while (totalBytes_ > config_.retentionBytes && segments_.size() > 1) {
        const auto &oldest = segments_.front();
        try {
            checkpointProducers(directory_, producers_, startOffset_, oldest.endOffset());
        } catch (const std::exception &error) {
            std::fprintf(stderr, "Retention deferred for %s: %s\n", directory_.c_str(),
                         error.what());
            return;
        }
        if (::unlink(oldest.path().c_str()) != 0) {
            // Retry on the next append without reporting an accepted write as failed.
            std::perror(oldest.path().c_str());
            return;
        }
        totalBytes_ -= oldest.sizeBytes();
        startOffset_ = oldest.endOffset();
        segments_.pop_front();
    }
}

std::int64_t PartitionLog::endOffset() const noexcept { return segments_.back().endOffset(); }

const ProducerBatch *PartitionLog::lastBatch(std::int64_t producerId) const noexcept {
    const auto it = producers_.find(producerId);
    return it == producers_.end() ? nullptr : &it->second;
}

std::int64_t PartitionLog::append(std::span<const std::uint8_t> bytes,
                                  const protocol::RecordBatch &batch) {
    const auto recordCount = batch.recordCount;
    if (bytes.size() > config_.maxBatchBytes) {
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
    if (active.shouldRoll(bytes.size(), config_.segmentBytes)) {
        createSegment(offset);
        active.seal();
    }
    if (batch.producerId >= 0) {
        // Allocate before writing so a successful append can always update the state.
        const auto [entry, inserted] = producers_.try_emplace(batch.producerId);
        try {
            segments_.back().append(stored.data(), recordCount);
        } catch (...) {
            if (inserted) {
                producers_.erase(entry);
            }
            throw;
        }
        entry->second = {batch.baseSequence, recordCount, offset};
    } else {
        segments_.back().append(stored.data(), recordCount);
    }
    totalBytes_ += bytes.size();
    applyRetention();
    return offset;
}

std::vector<StoredBatch> PartitionLog::read(std::int64_t offset, std::size_t maxBytes,
                                            bool allowOversizedFirst) const {
    if (offset < startOffset_ || offset > endOffset()) {
        throw std::out_of_range("Offset outside the partition log");
    }
    auto segment = std::ranges::partition_point(
        segments_, [offset](const LogSegment &segment) { return segment.endOffset() <= offset; });
    std::vector<StoredBatch> result;
    while (segment != segments_.end() && maxBytes > 0) {
        maxBytes = segment->readInto(offset, maxBytes, result, allowOversizedFirst);
        ++segment;
    }
    return result;
}

} // namespace storage
