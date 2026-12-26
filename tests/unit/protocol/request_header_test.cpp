#include "protocol/request_header.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>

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
