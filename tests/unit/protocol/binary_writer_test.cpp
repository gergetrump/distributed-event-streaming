#include "protocol/binary_reader.hpp"
#include "protocol/binary_writer.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

TEST(BinaryWriter, StartsEmpty) {
    const protocol::BinaryWriter writer;

    EXPECT_TRUE(writer.data().empty());
    EXPECT_EQ(writer.size(), 0);
}

TEST(BinaryWriter, WritesBooleansAsSingleBytes) {
    protocol::BinaryWriter writer;
    writer.writeBool(true);
    writer.writeBool(false);
    const std::uint8_t expected[]{1, 0};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
}

TEST(BinaryWriter, WritesSignedInt16InBigEndianOrder) {
    protocol::BinaryWriter writer;
    writer.writeInt16(258);
    writer.writeInt16(-2);
    writer.writeInt16(0);
    writer.writeInt16(INT16_MIN);
    writer.writeInt16(INT16_MAX);

    const std::uint8_t expected[]{0x01, 0x02, 0xff, 0xfe, 0x00, 0x00, 0x80, 0x00, 0x7f, 0xff};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
    EXPECT_EQ(writer.size(), 10);
}

TEST(BinaryWriter, WritesSignedInt32InBigEndianOrder) {
    protocol::BinaryWriter writer;
    writer.writeInt32(0x01020304);
    writer.writeInt32(-1);
    writer.writeInt32(0);
    writer.writeInt32(INT32_MIN);
    writer.writeInt32(INT32_MAX);

    const std::uint8_t expected[]{0x01, 0x02, 0x03, 0x04, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00,
                                  0x00, 0x00, 0x80, 0x00, 0x00, 0x00, 0x7f, 0xff, 0xff, 0xff};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
    EXPECT_EQ(writer.size(), 20);
}

TEST(BinaryWriter, AppendsKafkaRequestHeaderFieldsInOrder) {
    protocol::BinaryWriter writer;
    writer.writeInt16(18);
    writer.writeInt16(3);
    writer.writeInt32(1);

    const std::uint8_t expected[]{0x00, 0x12, 0x00, 0x03, 0x00, 0x00, 0x00, 0x01};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
    EXPECT_EQ(writer.size(), 8);
}

TEST(BinaryWriter, RoundTripsMixedValuesThroughBinaryReader) {
    protocol::BinaryWriter writer;
    writer.writeInt32(-123456);
    writer.writeInt16(42);
    writer.writeInt32(INT32_MAX);

    protocol::BinaryReader reader(writer.data());
    EXPECT_EQ(reader.readInt32(), -123456);
    EXPECT_EQ(reader.readInt16(), 42);
    EXPECT_EQ(reader.readInt32(), INT32_MAX);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryWriter, WritesDistinctNullAndEmptyStrings) {
    protocol::BinaryWriter writer;
    writer.writeNullableString(std::nullopt);
    writer.writeNullableString(std::string_view{});

    const std::uint8_t expected[]{0xff, 0xff, 0x00, 0x00};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
}

TEST(BinaryWriter, WritesNullableStringWithUtf8ByteLength) {
    protocol::BinaryWriter writer;
    writer.writeNullableString("café");

    const std::uint8_t expected[]{0x00, 0x05, 'c', 'a', 'f', 0xc3, 0xa9};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
}

TEST(BinaryWriter, RejectsOversizedNullableStringWithoutWriting) {
    protocol::BinaryWriter writer;
    writer.writeInt16(42);
    const std::string oversized(32768, 'x');

    EXPECT_THROW(writer.writeNullableString(oversized), std::length_error);
    const std::uint8_t expected[]{0x00, 0x2a};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
}

TEST(BinaryWriter, RoundTripsNullableStringsUpToTheSizeLimit) {
    const std::string longest(32767, 'x');
    protocol::BinaryWriter writer;
    writer.writeNullableString("ABC");
    writer.writeNullableString(std::nullopt);
    writer.writeNullableString("");
    writer.writeNullableString(longest);

    protocol::BinaryReader reader(writer.data());
    EXPECT_EQ(reader.readNullableString(), "ABC");
    EXPECT_EQ(reader.readNullableString(), std::nullopt);
    EXPECT_EQ(reader.readNullableString(), "");
    EXPECT_EQ(reader.readNullableString(), longest);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryWriter, WritesSingleByteUnsignedVarints) {
    protocol::BinaryWriter writer;
    writer.writeUnsignedVarint(0);
    writer.writeUnsignedVarint(1);
    writer.writeUnsignedVarint(127);

    const std::uint8_t expected[]{0x00, 0x01, 0x7f};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
}

TEST(BinaryWriter, WritesMultiByteUnsignedVarints) {
    protocol::BinaryWriter writer;
    writer.writeUnsignedVarint(128);
    writer.writeUnsignedVarint(300);
    writer.writeUnsignedVarint(UINT32_MAX);

    const std::uint8_t expected[]{0x80, 0x01, 0xac, 0x02, 0xff, 0xff, 0xff, 0xff, 0x0f};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
}

TEST(BinaryWriter, RoundTripsUnsignedVarintsAtByteBoundaries) {
    const std::uint32_t values[]{0,       127,     128,       16383,     16384,
                                 2097151, 2097152, 268435455, 268435456, UINT32_MAX};
    protocol::BinaryWriter writer;
    for (auto value : values) {
        writer.writeUnsignedVarint(value);
    }

    protocol::BinaryReader reader(writer.data());
    for (auto value : values) {
        EXPECT_EQ(reader.readUnsignedVarint(), value);
    }
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryWriter, AppendsEmptyTaggedFieldsAsZeroCount) {
    protocol::BinaryWriter writer;
    writer.writeInt16(42);
    writer.writeEmptyTaggedFields();

    const std::uint8_t expected[]{0x00, 0x2a, 0x00};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
}

TEST(BinaryWriter, WritesSigned64BitOffsets) {
    protocol::BinaryWriter writer;
    writer.writeInt64(0x0102030405060708LL);
    writer.writeInt64(-1);
    const std::uint8_t expected[]{1, 2, 3, 4, 5, 6, 7, 8, 255, 255, 255, 255, 255, 255, 255, 255};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
}

TEST(BinaryWriter, WritesAByteWithoutVarintEncoding) {
    protocol::BinaryWriter writer;
    writer.writeByte(0xff);
    const std::uint8_t expected[]{0xff};
    EXPECT_TRUE(std::ranges::equal(writer.data(), expected));
}
