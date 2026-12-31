#include "create_topics.hpp"
#include "request_limits.hpp"

#include <map>
#include <optional>
#include <stdexcept>
#include <system_error>
#include <vector>

namespace protocol {
namespace {

constexpr std::int16_t invalidTopic = 17;
constexpr std::int16_t topicAlreadyExists = 36;
constexpr std::int16_t invalidPartitions = 37;
constexpr std::int16_t invalidReplicationFactor = 38;
constexpr std::int16_t invalidReplicaAssignment = 39;
constexpr std::int16_t invalidConfig = 40;
constexpr std::int16_t invalidRequest = 42;
constexpr std::int16_t storageError = 56;

struct Topic {
    std::string_view name;
    std::int16_t error;
};

std::int32_t arraySize(BinaryReader &reader, std::int32_t &remaining) {
    const auto count = reader.readInt32();
    checkEntryCount(count, remaining);
    remaining -= count;
    return count;
}

std::string_view requiredString(BinaryReader &reader) {
    const auto value = reader.readNullableString();
    if (!value) {
        throw std::invalid_argument("Missing CreateTopics string");
    }
    return *value;
}

Topic readTopic(BinaryReader &reader, std::int32_t &remaining) {
    const auto name = requiredString(reader);
    const auto partitions = reader.readInt32();
    const auto replicas = reader.readInt16();
    const auto assignments = arraySize(reader, remaining);
    for (std::int32_t i = 0; i < assignments; ++i) {
        reader.readInt32();
        reader.readBytes(static_cast<std::size_t>(arraySize(reader, remaining)) * 4);
    }
    const auto configs = arraySize(reader, remaining);
    for (std::int32_t i = 0; i < configs; ++i) {
        requiredString(reader);
        reader.readNullableString();
    }
    if (!validTopicName(name) || name == "__consumer_offsets") {
        return {name, invalidTopic};
    }
    if (assignments) {
        return {name, invalidReplicaAssignment};
    }
    if (partitions != 1 && partitions != -1) {
        return {name, invalidPartitions};
    }
    if (replicas != 1 && replicas != -1) {
        return {name, invalidReplicationFactor};
    }
    if (configs) {
        return {name, invalidConfig};
    }
    return {name, 0};
}

} // namespace

void handleCreateTopics(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker) {
    const auto count = reader.readInt32();
    checkEntryCount(count);
    auto remaining = maxRequestEntries;
    std::vector<Topic> topics;
    std::map<std::string_view, std::size_t> first;
    std::size_t responseSize = 12;
    for (std::int32_t i = 0; i < count; ++i) {
        auto topic = readTopic(reader, remaining);
        const auto [it, inserted] = first.try_emplace(topic.name, topics.size());
        if (!inserted) {
            topics[it->second].error = topic.error = invalidRequest;
        }
        responseSize += 6 + topic.name.size();
        topics.push_back(topic);
    }
    const auto timeout = reader.readInt32();
    const auto validateOnly = reader.readBool();
    if (reader.remaining()) {
        throw std::invalid_argument("Trailing CreateTopics bytes");
    }
    if (responseSize > broker.maxFrameBytes) {
        throw std::length_error("CreateTopics response exceeds the frame limit");
    }

    writer.writeInt32(0);
    writer.writeInt32(count);
    auto topicCount = broker.topics.size();
    for (auto [name, error] : topics) {
        std::optional<std::string_view> message;
        if (timeout < 0) {
            error = invalidRequest;
        } else if (!error && broker.topics.contains(name)) {
            error = topicAlreadyExists;
        } else if (!error && topicCount >= broker.maxTopics) {
            error = invalidRequest;
            constexpr std::string_view reason = "Broker topic limit reached";
            if (responseSize + reason.size() <= broker.maxFrameBytes) {
                message = reason;
                responseSize += reason.size();
            }
        } else if (!error) {
            try {
                const auto directory = broker.topicDirectory(name);
                const auto status = std::filesystem::symlink_status(directory);
                if (std::filesystem::exists(status) && (!std::filesystem::is_directory(status) ||
                                                        !std::filesystem::is_empty(directory))) {
                    error = storageError;
                } else if (!validateOnly) {
                    broker.addTopic(name);
                }
                if (!error) {
                    ++topicCount;
                }
            } catch (const std::system_error &) {
                error = storageError;
            }
        }
        writer.writeNullableString(name);
        writer.writeInt16(error);
        writer.writeNullableString(message);
    }
}

} // namespace protocol
