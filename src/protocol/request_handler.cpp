#include "request_handler.hpp"

#include <algorithm>
#include <stdexcept>
#include <string_view>

namespace protocol {
namespace {

constexpr std::int16_t apiVersionsKey = 18;
constexpr std::int16_t maxSupportedVersion = 4;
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
    if (request.apiVersion > maxSupportedVersion) {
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
    const auto count = error == invalidRequest ? 0 : 1;

    writer.writeInt16(error);
    if (flexible) {
        writer.writeUnsignedVarint(count + 1);
    } else {
        writer.writeInt32(count);
    }
    if (count != 0) {
        writer.writeInt16(apiVersionsKey);
        writer.writeInt16(0);
        writer.writeInt16(maxSupportedVersion);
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
    if (request.apiKey != apiVersionsKey && request.isFlexible()) {
        writer.writeEmptyTaggedFields();
    }
}

std::vector<std::uint8_t> handleRequest(std::span<const std::uint8_t> payload) {
    BinaryReader reader(payload);
    const auto request = decodeRequestHeader(reader);
    if (request.apiKey != apiVersionsKey) {
        throw std::invalid_argument("Unsupported Kafka API");
    }

    const auto error = readApiVersions(reader, request);
    BinaryWriter writer;
    encodeResponseHeader(writer, request);
    writeApiVersions(writer, request, error);
    return {writer.data().begin(), writer.data().end()};
}

} // namespace protocol
