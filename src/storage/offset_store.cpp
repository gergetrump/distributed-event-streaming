#include "offset_store.hpp"
#include "protocol/binary_reader.hpp"
#include "protocol/binary_writer.hpp"
#include "protocol/record_batch.hpp"

#include <stdexcept>

namespace storage {
namespace {

constexpr std::int16_t offsetVersion = 0;

LogConfig internalConfig(LogConfig config) {
    config.retentionBytes = UINT64_MAX;
    config.baseOffset = 0;
    return config;
}

void validateKey(std::string_view group, std::string_view topic, std::int32_t partition) {
    if (group.empty() || topic.empty() || partition < 0) {
        throw std::invalid_argument("Invalid consumer offset key");
    }
}

protocol::BinaryWriter encodeKey(std::string_view group, std::string_view topic,
                                 std::int32_t partition) {
    validateKey(group, topic, partition);
    protocol::BinaryWriter key;
    key.writeInt16(offsetVersion);
    key.writeNullableString(group);
    key.writeNullableString(topic);
    key.writeInt32(partition);
    return key;
}

std::string cacheKey(std::span<const std::uint8_t> bytes) { return {bytes.begin(), bytes.end()}; }

std::int64_t decodeOffset(protocol::RecordView record) {
    protocol::BinaryReader key(record.key);
    if (key.readInt16() != offsetVersion) {
        throw std::invalid_argument("Unsupported consumer offset version");
    }
    const auto group = key.readNullableString();
    const auto topic = key.readNullableString();
    validateKey(group.value_or(""), topic.value_or(""), key.readInt32());

    protocol::BinaryReader value(record.value);
    const auto offset = value.readInt64();
    if (offset < 0 || key.remaining() || value.remaining()) {
        throw std::invalid_argument("Invalid consumer offset record");
    }
    return offset;
}

} // namespace

OffsetStore::OffsetStore(const std::filesystem::path &dataDir, LogConfig config)
    : log_(dataDir / "internal" / "__consumer_offsets-0", internalConfig(config)) {
    if (log_.startOffset() != 0) {
        throw std::runtime_error("Missing initial consumer offset segment");
    }
    std::int64_t position = 0;
    while (position < log_.endOffset()) {
        for (const auto &batch : log_.read(position, 64 * 1024)) {
            const auto record = protocol::decodeSingleRecordBatch(batch.bytes, position);
            offsets_[cacheKey(record.key)] = decodeOffset(record);
            ++position;
        }
    }
}

void OffsetStore::commit(std::string_view group, std::string_view topic, std::int32_t partition,
                         std::int64_t nextOffset) {
    if (nextOffset < 0) {
        throw std::invalid_argument("Negative consumer offset");
    }
    const auto key = encodeKey(group, topic, partition);
    protocol::BinaryWriter value;
    value.writeInt64(nextOffset);
    const auto batch = protocol::encodeSingleRecordBatch({key.data(), value.data()});
    // Reserve the cache entry before writing so an allocation cannot fail after the append.
    const auto [entry, inserted] = offsets_.try_emplace(cacheKey(key.data()));
    try {
        log_.append(batch, 1);
    } catch (...) {
        if (inserted) {
            offsets_.erase(entry);
        }
        throw;
    }
    entry->second = nextOffset;
}

std::optional<std::int64_t> OffsetStore::fetch(std::string_view group, std::string_view topic,
                                               std::int32_t partition) const {
    const auto key = encodeKey(group, topic, partition);
    const auto found = offsets_.find(cacheKey(key.data()));
    if (found == offsets_.end()) {
        return std::nullopt;
    }
    return found->second;
}

} // namespace storage
