#include "producer_state.hpp"
#include "protocol/binary_reader.hpp"
#include "protocol/binary_writer.hpp"
#include "protocol/record_batch.hpp"

#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <fstream>
#include <stdexcept>
#include <system_error>
#include <vector>

namespace storage {
namespace {
constexpr std::int16_t version = 0;
} // namespace

void restoreProducers(const std::filesystem::path &directory, ProducerState &producers,
                      std::int64_t startOffset, std::int64_t endOffset) {
    const auto path = directory / producerSnapshot;
    if (!std::filesystem::exists(path)) {
        return;
    }
    const auto size = std::filesystem::file_size(path);
    if (!size || size > INT32_MAX) {
        throw std::runtime_error("Invalid producer snapshot size");
    }
    std::vector<std::uint8_t> bytes(size);
    std::ifstream input(path, std::ios::binary);
    input.exceptions(std::ios::failbit | std::ios::badbit);
    input.read(reinterpret_cast<char *>(bytes.data()), size);
    const auto record = protocol::decodeSingleRecordBatch(bytes, 0);
    protocol::BinaryReader reader(record.value);
    if (!record.key.empty() || reader.readInt16() != version) {
        throw std::runtime_error("Unsupported producer snapshot");
    }
    const auto boundary = reader.readInt64();
    if (boundary < 0 || boundary > endOffset) {
        throw std::runtime_error("Producer snapshot ahead of log");
    }
    std::int64_t previous = -1;
    while (reader.remaining()) {
        const auto id = reader.readInt64();
        const ProducerBatch batch{reader.readInt32(), reader.readInt32(), reader.readInt64()};
        if (id <= previous || batch.sequence < 0 || batch.count <= 0 || batch.offset < 0 ||
            batch.offset > boundary - batch.count) {
            throw std::runtime_error("Invalid producer snapshot entry");
        }
        previous = id;
        // A retained batch is newer, or deletion stopped after the snapshot was published.
        if (batch.offset < startOffset) {
            producers.try_emplace(id, batch);
        }
    }
}

void checkpointProducers(const std::filesystem::path &directory, const ProducerState &producers,
                         std::int64_t startOffset, std::int64_t nextStart) {
    if (std::ranges::none_of(producers, [&](const auto &entry) {
            return entry.second.offset >= startOffset && entry.second.offset < nextStart;
        })) {
        return;
    }
    protocol::BinaryWriter value;
    value.writeInt16(version);
    value.writeInt64(nextStart);
    for (const auto &[id, batch] : producers) {
        if (batch.offset < nextStart) {
            value.writeInt64(id);
            value.writeInt32(batch.sequence);
            value.writeInt32(batch.count);
            value.writeInt64(batch.offset);
        }
    }
    const auto bytes = protocol::encodeSingleRecordBatch({{}, value.data()});
    const auto temporary = directory / "producer.snapshot.tmp";
    if (::unlink(temporary.c_str()) != 0 && errno != ENOENT) {
        throw std::system_error(errno, std::generic_category(), temporary.string());
    }
    {
        std::ofstream output;
        output.exceptions(std::ios::failbit | std::ios::badbit);
        output.open(temporary, std::ios::binary | std::ios::noreplace);
        output.write(reinterpret_cast<const char *>(bytes.data()), bytes.size());
        output.close();
    }
    std::filesystem::rename(temporary, directory / producerSnapshot);
}

} // namespace storage
