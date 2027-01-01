#include "metadata.hpp"
#include "partition_request.hpp"
#include "request_limits.hpp"

#include <algorithm>
#include <optional>
#include <set>
#include <stdexcept>

namespace protocol {
namespace {

constexpr std::int32_t brokerId = 1;
constexpr std::int16_t unknownTopicOrPartition = 3;
constexpr std::int16_t invalidTopic = 17;

void writePartition(BinaryWriter &writer) {
    writer.writeInt16(0); // error code
    writer.writeInt32(0); // partition
    writer.writeInt32(brokerId);
    writer.writeInt32(0); // leader epoch
    writer.writeInt32(1); // replicas
    writer.writeInt32(brokerId);
    writer.writeInt32(1); // in-sync replicas
    writer.writeInt32(brokerId);
    writer.writeInt32(0); // offline replicas
}

void writeTopic(BinaryWriter &writer, std::string_view name, const BrokerMetadata &broker) {
    std::int16_t error = 0;
    if (!validTopicName(name)) {
        error = invalidTopic;
    } else if (!broker.topics.contains(name)) {
        error = unknownTopicOrPartition;
    }

    writer.writeInt16(error);
    writer.writeNullableString(name);
    writer.writeBool(false); // internal
    writer.writeInt32(error == 0 ? 1 : 0);
    if (error == 0) {
        writePartition(writer);
    }
    if (writer.size() > broker.maxFrameBytes) {
        throw std::length_error("Metadata response exceeds the frame limit");
    }
}

} // namespace

void BrokerMetadata::expireGroups() {
    std::erase_if(groups, [](auto &entry) {
        auto &group = entry.second;
        group.checkDeadline();
        return group.lifecycle.state() == coordinator::GroupState::Empty;
    });
}

bool validTopicName(std::string_view name) {
    return !name.empty() && name.size() <= 249 && name != "." && name != ".." &&
           std::ranges::all_of(name, [](char c) {
               return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                      c == '.' || c == '_' || c == '-';
           });
}

std::filesystem::path BrokerMetadata::topicDirectory(std::string_view name) const {
    return dataDir / (std::string(name) + "-0");
}

void BrokerMetadata::openTopics(std::span<const std::string_view> requested) {
    std::set<std::string> names;
    const auto include = [&](std::string_view name) {
        names.emplace(name);
        if (names.size() > maxTopics) {
            throw std::runtime_error("Startup exceeds topic limit of " + std::to_string(maxTopics));
        }
    };
    for (const auto name : requested) {
        include(name);
    }
    std::filesystem::create_directories(dataDir);
    for (const auto &entry : std::filesystem::directory_iterator(dataDir)) {
        const auto directory = entry.path().filename().string();
        if (!directory.ends_with("-0") || !std::filesystem::is_directory(entry.symlink_status())) {
            continue;
        }
        const auto name = directory.substr(0, directory.size() - 2);
        if (!validTopicName(name) || name == "__consumer_offsets" || names.contains(name)) {
            continue;
        }
        for (const auto &file : std::filesystem::directory_iterator(entry.path())) {
            const auto filename = file.path().filename().string();
            const bool segment = filename.size() == 24 && filename.ends_with(".log") &&
                                 filename.find_first_not_of("0123456789") == 20;
            if (segment || filename == storage::producerSnapshot) {
                include(name);
                break;
            }
        }
    }
    // Opening a partition can truncate incomplete writes or apply retention.
    for (const auto &name : names) {
        addTopic(name);
    }
}

void BrokerMetadata::addTopic(std::string_view name) {
    if (name == "__consumer_offsets") {
        throw std::invalid_argument("__consumer_offsets is reserved for the broker");
    }
    if (!validTopicName(name)) {
        throw std::invalid_argument("Invalid topic name: " + std::string(name));
    }
    auto config = logConfig;
    config.maxBatchBytes = maxFetchBatchBytes(maxFrameBytes, name);
    topics.try_emplace(std::string(name), topicDirectory(name), config);
}

void writeBrokerEndpoint(BinaryWriter &writer, const BrokerMetadata &broker) {
    writer.writeInt32(brokerId);
    writer.writeNullableString("127.0.0.1");
    writer.writeInt32(broker.port);
}

void handleMetadata(BinaryReader &reader, BinaryWriter &writer, const BrokerMetadata &broker) {
    const auto count = reader.readInt32();
    if (count != -1) {
        checkEntryCount(count);
    }

    writer.writeInt32(0); // throttle time
    writer.writeInt32(1); // brokers
    writeBrokerEndpoint(writer, broker);
    writer.writeNullableString(std::nullopt); // rack
    writer.writeNullableString(std::nullopt); // cluster ID
    writer.writeInt32(brokerId);              // controller

    if (count == -1) {
        writer.writeInt32(broker.topics.size());
        for (const auto &[name, log] : broker.topics) {
            writeTopic(writer, name, broker);
        }
    } else {
        writer.writeInt32(count);
        for (std::int32_t i = 0; i < count; ++i) {
            const auto name = reader.readNullableString();
            if (!name) {
                throw std::invalid_argument("Null topic name in Metadata request");
            }
            writeTopic(writer, *name, broker);
        }
    }

    reader.readBool(); // The broker disables automatic topic creation.
    if (reader.remaining() != 0) {
        throw std::invalid_argument("Trailing bytes in Metadata request");
    }
}

} // namespace protocol
