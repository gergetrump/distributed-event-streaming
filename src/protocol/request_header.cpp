#include "request_header.hpp"

#include <stdexcept>

namespace protocol {
namespace {

// First flexible versions from Kafka 4.1's request schemas.
std::int16_t firstFlexibleVersion(std::int16_t apiKey) {
    switch (apiKey) {
    case 0: // Produce
    case 3: // Metadata
        return 9;
    case 1: // Fetch
        return 12;
    case 2:  // ListOffsets
    case 9:  // OffsetFetch
    case 11: // JoinGroup
        return 6;
    case 8: // OffsetCommit
        return 8;
    case 10: // FindCoordinator
    case 18: // ApiVersions
        return 3;
    case 12: // Heartbeat
    case 13: // LeaveGroup
    case 14: // SyncGroup
        return 4;
    case 19: // CreateTopics
        return 5;
    case 22: // InitProducerId
        return 2;
    default:
        throw std::invalid_argument("Unknown request header format for API key");
    }
}

} // namespace

bool RequestHeader::isFlexible() const { return apiVersion >= firstFlexibleVersion(apiKey); }

RequestHeader decodeRequestHeaderPrefix(BinaryReader &reader) {
    constexpr auto prefixSize = 8;
    if (reader.remaining() < prefixSize) {
        throw std::out_of_range("Incomplete request header prefix");
    }

    return RequestHeader{
        .apiKey = reader.readInt16(),
        .apiVersion = reader.readInt16(),
        .correlationId = reader.readInt32(),
    };
}

RequestHeader decodeRequestHeader(BinaryReader &reader) {
    auto cursor = reader;
    auto header = decodeRequestHeaderPrefix(cursor);
    if (header.apiVersion < 0) {
        throw std::invalid_argument("Negative request API version");
    }

    const bool flexible = header.isFlexible();
    header.clientId = cursor.readNullableString();
    if (flexible) {
        cursor.skipTaggedFields();
    }

    reader = cursor;
    return header;
}

} // namespace protocol
