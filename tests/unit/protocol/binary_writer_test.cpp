#include "protocol/binary_reader.hpp"
#include "protocol/binary_writer.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>

TEST(BinaryWriter, StartsEmpty) {
    const protocol::BinaryWriter writer;

    EXPECT_TRUE(writer.data().empty());
    EXPECT_EQ(writer.size(), 0);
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
