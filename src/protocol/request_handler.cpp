#include "request_handler.hpp"
#include "create_topics.hpp"
#include "fetch.hpp"
#include "find_coordinator.hpp"
#include "heartbeat.hpp"
#include "init_producer_id.hpp"
#include "join_group.hpp"
#include "leave_group.hpp"
#include "list_offsets.hpp"
#include "offset_commit.hpp"
#include "offset_fetch.hpp"
#include "produce.hpp"
#include "sync_group.hpp"

#include <algorithm>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace protocol {
namespace {

struct ApiVersionRange {
    std::int16_t key;
    std::int16_t min;
    std::int16_t max;
};

constexpr ApiVersionRange apiVersions{18, 0, 4};
constexpr ApiVersionRange supportedApis[]{
    {produceKey, produceVersion, produceVersion},
    {fetchKey, fetchVersion, fetchVersion},
    {listOffsetsKey, listOffsetsVersion, listOffsetsVersion},
    {metadataKey, metadataVersion, metadataVersion},
    {offsetCommitKey, offsetCommitVersion, offsetCommitVersion},
    {offsetFetchKey, offsetFetchVersion, offsetFetchVersion},
    {findCoordinatorKey, findCoordinatorVersion, findCoordinatorVersion},
    {joinGroupKey, joinGroupVersion, joinGroupVersion},
    {heartbeatKey, heartbeatVersion, heartbeatVersion},
    {leaveGroupKey, leaveGroupMinVersion, leaveGroupMaxVersion},
    {syncGroupKey, syncGroupVersion, syncGroupVersion},
    apiVersions,
    {createTopicsKey, createTopicsVersion, createTopicsVersion},
    {initProducerIdKey, initProducerIdVersion, initProducerIdVersion}};
constexpr std::int16_t unsupportedVersion = 35;
constexpr std::int16_t invalidRequest = 42;

bool validIdentifier(std::string_view value) {
    const auto alphanumeric = [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9');
    };
    return !value.empty() && alphanumeric(value.front()) && alphanumeric(value.back()) &&
           std::ranges::all_of(
               value, [alphanumeric](char c) { return alphanumeric(c) || c == '.' || c == '-'; });
}

std::int16_t readApiVersions(BinaryReader &reader, const RequestHeader &request) {
    if (request.apiVersion > apiVersions.max) {
        return unsupportedVersion;
    }

    bool valid = true;
    if (request.isFlexible()) {
        const auto name = reader.readCompactString();
        const auto version = reader.readCompactString();
        reader.skipTaggedFields();
        valid = validIdentifier(name) && validIdentifier(version);
    }
    if (reader.remaining() != 0) {
        throw std::invalid_argument("Trailing bytes in ApiVersions request");
    }
    return valid ? 0 : invalidRequest;
}

void writeApiVersions(BinaryWriter &writer, const RequestHeader &request, std::int16_t error) {
    // Unsupported versions use the v0 response format so the client can retry.
    const auto version = error == unsupportedVersion ? 0 : request.apiVersion;
    const bool flexible = version != 0 && request.isFlexible();
    std::span<const ApiVersionRange> apis = supportedApis;
    if (error == unsupportedVersion) {
        apis = {&apiVersions, 1};
    } else if (error == invalidRequest) {
        apis = {};
    }

    writer.writeInt16(error);
    if (flexible) {
        writer.writeUnsignedVarint(apis.size() + 1);
    } else {
        writer.writeInt32(apis.size());
    }
    for (const auto &api : apis) {
        writer.writeInt16(api.key);
        writer.writeInt16(api.min);
        writer.writeInt16(api.max);
        if (flexible) {
            writer.writeEmptyTaggedFields();
        }
    }
    if (version >= 1) {
        writer.writeInt32(0); // throttle time in milliseconds
    }
    if (flexible) {
        writer.writeEmptyTaggedFields();
    }
}

} // namespace

void encodeResponseHeader(BinaryWriter &writer, const RequestHeader &request) {
    writer.writeInt32(request.correlationId);
    // ApiVersions always uses response header v0, even for flexible bodies.
    if (request.apiKey != apiVersions.key && request.isFlexible()) {
        writer.writeEmptyTaggedFields();
    }
}

std::vector<std::uint8_t> handleRequest(std::span<const std::uint8_t> payload,
                                        BrokerMetadata &broker, network::PendingReply *pending) {
    BinaryReader reader(payload);
    const auto request = decodeRequestHeader(reader);
    BinaryWriter writer;
    encodeResponseHeader(writer, request);
    switch (request.apiKey) {
    case produceKey:
        if (request.apiVersion != produceVersion) {
            throw std::invalid_argument("Unsupported Produce version");
        }
        if (!handleProduce(reader, writer, broker)) {
            return {};
        }
        break;
    case fetchKey:
        if (request.apiVersion != fetchVersion) {
            throw std::invalid_argument("Unsupported Fetch version");
        }
        handleFetch(reader, writer, broker);
        break;
    case listOffsetsKey:
        if (request.apiVersion != listOffsetsVersion) {
            throw std::invalid_argument("Unsupported ListOffsets version");
        }
        handleListOffsets(reader, writer, broker);
        break;
    case offsetCommitKey:
        if (request.apiVersion != offsetCommitVersion) {
            throw std::invalid_argument("Unsupported OffsetCommit version");
        }
        handleOffsetCommit(reader, writer, broker);
        break;
    case offsetFetchKey:
        if (request.apiVersion != offsetFetchVersion) {
            throw std::invalid_argument("Unsupported OffsetFetch version");
        }
        handleOffsetFetch(reader, writer, broker);
        break;
    case heartbeatKey:
        if (request.apiVersion != heartbeatVersion) {
            throw std::invalid_argument("Unsupported Heartbeat version");
        }
        handleHeartbeat(reader, writer, broker);
        break;
    case leaveGroupKey:
        if (request.apiVersion < leaveGroupMinVersion ||
            request.apiVersion > leaveGroupMaxVersion) {
            throw std::invalid_argument("Unsupported LeaveGroup version");
        }
        handleLeaveGroup(reader, writer, broker);
        break;
    case syncGroupKey:
        if (request.apiVersion != syncGroupVersion) {
            throw std::invalid_argument("Unsupported SyncGroup version");
        }
        handleSyncGroup(reader, writer, broker, pending);
        break;
    case joinGroupKey:
        if (request.apiVersion != joinGroupVersion) {
            throw std::invalid_argument("Unsupported JoinGroup version");
        }
        handleJoinGroup(reader, writer, broker, pending);
        break;
    case findCoordinatorKey:
        if (request.apiVersion != findCoordinatorVersion) {
            throw std::invalid_argument("Unsupported FindCoordinator version");
        }
        handleFindCoordinator(reader, writer, broker);
        break;
    case createTopicsKey:
        if (request.apiVersion != createTopicsVersion) {
            throw std::invalid_argument("Unsupported CreateTopics version");
        }
        handleCreateTopics(reader, writer, broker);
        break;
    case initProducerIdKey:
        if (request.apiVersion != initProducerIdVersion) {
            throw std::invalid_argument("Unsupported InitProducerId version");
        }
        handleInitProducerId(reader, writer, broker);
        break;
    case apiVersions.key:
        writeApiVersions(writer, request, readApiVersions(reader, request));
        break;
    case metadataKey:
        if (request.apiVersion != metadataVersion) {
            throw std::invalid_argument("Unsupported Metadata version");
        }
        handleMetadata(reader, writer, broker);
        break;
    default:
        throw std::invalid_argument("Unsupported Kafka API");
    }
    return std::move(writer).takeBytes();
}

} // namespace protocol
