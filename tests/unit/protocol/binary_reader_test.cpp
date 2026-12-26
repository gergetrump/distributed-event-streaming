#include "protocol/binary_reader.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <stdexcept>
#include <vector>

TEST(BinaryReader, ReadsInt16InBigEndianOrder) {
    const std::vector<std::uint8_t> data{0x01, 0x02};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.remaining(), 2);
    EXPECT_EQ(reader.readInt16(), 258);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, ReadsConsecutiveSignedInt16Values) {
    const std::uint8_t data[]{0x00, 0x00, 0xff, 0xfe, 0x7f, 0xff, 0x80, 0x00};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readInt16(), 0);
    EXPECT_EQ(reader.readInt16(), -2);
    EXPECT_EQ(reader.readInt16(), INT16_MAX);
    EXPECT_EQ(reader.readInt16(), INT16_MIN);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, RejectsIncompleteInt16WithoutAdvancing) {
    const std::uint8_t data[]{0x12};
    protocol::BinaryReader reader(data);

    EXPECT_THROW(reader.readInt16(), std::out_of_range);
    EXPECT_EQ(reader.remaining(), 1);
}

TEST(BinaryReader, ReadsInt32InBigEndianOrder) {
    const std::uint8_t data[]{0x01, 0x02, 0x03, 0x04};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readInt32(), 0x01020304);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, ReadsConsecutiveSignedInt32Values) {
    const std::uint8_t data[]{0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff,
                              0x7f, 0xff, 0xff, 0xff, 0x80, 0x00, 0x00, 0x00};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readInt32(), 0);
    EXPECT_EQ(reader.readInt32(), -1);
    EXPECT_EQ(reader.readInt32(), INT32_MAX);
    EXPECT_EQ(reader.readInt32(), INT32_MIN);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, ReadsKafkaRequestHeaderPrefix) {
    const std::uint8_t data[]{0x00, 0x12, 0x00, 0x03, 0x00, 0x00, 0x00, 0x01};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readInt16(), 18);
    EXPECT_EQ(reader.remaining(), 6);
    EXPECT_EQ(reader.readInt16(), 3);
    EXPECT_EQ(reader.remaining(), 4);
    EXPECT_EQ(reader.readInt32(), 1);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, RejectsReadsFromEmptyInput) {
    protocol::BinaryReader reader({});

    EXPECT_THROW(reader.readInt16(), std::out_of_range);
    EXPECT_THROW(reader.readInt32(), std::out_of_range);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, RejectsIncompleteInt32WithoutAdvancing) {
    const std::uint8_t data[]{0x00, 0x12, 0x00, 0x03, 0x42};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readInt16(), 18);
    EXPECT_THROW(reader.readInt32(), std::out_of_range);
    EXPECT_EQ(reader.remaining(), 3);
    EXPECT_EQ(reader.readInt16(), 3);
    EXPECT_THROW(reader.readInt32(), std::out_of_range);
    EXPECT_EQ(reader.remaining(), 1);
}

TEST(BinaryReader, CanReadInt16AfterInt32FailsWithTwoBytesLeft) {
    const std::uint8_t data[]{0x01, 0x02};
    protocol::BinaryReader reader(data);

    EXPECT_THROW(reader.readInt32(), std::out_of_range);
    EXPECT_EQ(reader.remaining(), 2);
    EXPECT_EQ(reader.readInt16(), 258);
}
