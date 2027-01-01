#include "protocol/request_header.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>

TEST(RequestHeader, DecodesApiVersionsPrefix) {
    const std::uint8_t data[]{0x00, 0x12, 0x00, 0x03, 0x00, 0x00, 0x00, 0x01};
    protocol::BinaryReader reader(data);

    const auto header = protocol::decodeRequestHeaderPrefix(reader);

    EXPECT_EQ(header.apiKey, 18);
    EXPECT_EQ(header.apiVersion, 3);
    EXPECT_EQ(header.correlationId, 1);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(RequestHeader, LeavesFieldsAfterThePrefixUnread) {
    const std::uint8_t data[]{0x00, 0x01, 0x00, 0x0b, 0x12, 0x34, 0x56, 0x78, 0xff, 0xff};
    protocol::BinaryReader reader(data);

    const auto header = protocol::decodeRequestHeaderPrefix(reader);

    EXPECT_EQ(header.apiKey, 1);
    EXPECT_EQ(header.apiVersion, 11);
    EXPECT_EQ(header.correlationId, 0x12345678);
    EXPECT_EQ(reader.remaining(), 2);
    EXPECT_EQ(reader.readInt16(), -1);
}

TEST(RequestHeader, RejectsIncompletePrefixesWithoutAdvancing) {
    const std::uint8_t data[]{0x00, 0x12, 0x00, 0x03, 0x00, 0x00, 0x00, 0x01};
    for (std::size_t length = 0; length < sizeof(data); ++length) {
        SCOPED_TRACE(length);
        protocol::BinaryReader reader(std::span{data}.first(length));

        EXPECT_THROW(protocol::decodeRequestHeaderPrefix(reader), std::out_of_range);
        EXPECT_EQ(reader.remaining(), length);
    }
}

TEST(RequestHeader, DecodesClassicHeaderAndLeavesBodyUnread) {
    const std::uint8_t data[]{0x00, 0x03, 0x00, 0x08, 0x00, 0x00, 0x00, 0x2a,
                              0x00, 0x03, 'a',  'p',  'p',  0x00, 0x01};
    protocol::BinaryReader reader(data);

    const auto header = protocol::decodeRequestHeader(reader);

    EXPECT_EQ(header.apiKey, 3);
    EXPECT_EQ(header.apiVersion, 8);
    EXPECT_EQ(header.correlationId, 42);
    EXPECT_EQ(header.clientId, "app");
    EXPECT_EQ(reader.readInt16(), 1);
}

TEST(RequestHeader, ReadsFlexibleClientIdWithTwoByteLengthAndSkipsUnknownTags) {
    const std::uint8_t data[]{0x00, 0x12, 0x00, 0x03, 0xff, 0xff, 0xff, 0xff, 0x00, 0x05, 'c',
                              'a',  'f',  0xc3, 0xa9, 0x01, 0x03, 0x02, 0xaa, 0xbb, 0x02, 'x'};
    protocol::BinaryReader reader(data);

    const auto header = protocol::decodeRequestHeader(reader);

    EXPECT_EQ(header.apiKey, 18);
    EXPECT_EQ(header.apiVersion, 3);
    EXPECT_EQ(header.correlationId, -1);
    EXPECT_EQ(header.clientId, "café");
    EXPECT_EQ(reader.readInt16(), 0x0278);
}

TEST(RequestHeader, DistinguishesNullAndEmptyClientIds) {
    const std::uint8_t data[]{0x00, 0x12, 0x00, 0x00, 0, 0, 0, 1, 0xff, 0xff, 0x00,
                              0x12, 0x00, 0x03, 0,    0, 0, 2, 0, 0,    0};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(protocol::decodeRequestHeader(reader).clientId, std::nullopt);
    EXPECT_EQ(protocol::decodeRequestHeader(reader).clientId, std::string_view{});
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(RequestHeader, SelectsHeaderFormatByApiKeyAndVersion) {
    struct Boundary {
        std::uint8_t key;
        std::uint8_t firstFlexibleVersion;
    };
    const Boundary boundaries[]{{0, 9},  {1, 12}, {2, 6},  {3, 9},  {8, 8},  {9, 6},  {10, 3},
                                {11, 6}, {12, 4}, {13, 4}, {14, 4}, {18, 3}, {19, 5}, {22, 2}};
    for (const auto [key, version] : boundaries) {
        SCOPED_TRACE(static_cast<int>(key));
        std::uint8_t data[]{0, key, 0, version, 0, 0, 0, 1, 0xff, 0xff, 0, 0x2a};
        protocol::BinaryReader flexible(data);
        protocol::decodeRequestHeader(flexible);
        EXPECT_EQ(flexible.remaining(), 1);

        --data[3];
        protocol::BinaryReader classic(data);
        protocol::decodeRequestHeader(classic);
        EXPECT_EQ(classic.remaining(), 2);
    }
}

TEST(RequestHeader, RejectsTruncatedHeadersWithoutAdvancing) {
    const std::uint8_t data[]{0, 18, 0, 3, 0, 0, 0, 1, 0, 2, 'i', 'd', 1, 5, 2, 0xaa, 0xbb};
    for (std::size_t length = 0; length < sizeof(data); ++length) {
        SCOPED_TRACE(length);
        protocol::BinaryReader reader(std::span{data}.first(length));
        EXPECT_THROW(protocol::decodeRequestHeader(reader), std::out_of_range);
        EXPECT_EQ(reader.remaining(), length);
    }
}

TEST(RequestHeader, RejectsMalformedHeadersWithoutAdvancing) {
    const std::uint8_t invalidLength[]{0, 18, 0, 2, 0, 0, 0, 1, 0xff, 0xfe};
    const std::uint8_t duplicateTags[]{0, 18, 0, 3, 0, 0, 0, 1, 0, 0, 2, 1, 0, 1, 0};
    const std::uint8_t unknownKey[]{0, 99, 0, 0, 0, 0, 0, 1, 0, 0};
    const std::uint8_t negativeVersion[]{0, 18, 0xff, 0xff, 0, 0, 0, 1, 0, 0};
    const std::span<const std::uint8_t> cases[]{invalidLength, duplicateTags, unknownKey,
                                                negativeVersion};
    for (const auto data : cases) {
        protocol::BinaryReader reader(data);
        EXPECT_THROW(protocol::decodeRequestHeader(reader), std::invalid_argument);
        EXPECT_EQ(reader.remaining(), data.size());
    }
}
