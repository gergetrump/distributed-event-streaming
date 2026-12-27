#include "protocol/binary_reader.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

TEST(BinaryReader, ReadsBooleansAndLeavesInvalidInputUnread) {
    const std::uint8_t data[]{0, 1, 2};
    protocol::BinaryReader reader(data);
    EXPECT_FALSE(reader.readBool());
    EXPECT_TRUE(reader.readBool());
    EXPECT_THROW(reader.readBool(), std::invalid_argument);
    EXPECT_EQ(reader.remaining(), 1);
    protocol::BinaryReader empty({});
    EXPECT_THROW(empty.readBool(), std::out_of_range);
}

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

TEST(BinaryReader, DistinguishesNullAndEmptyStrings) {
    const std::uint8_t data[]{0xff, 0xff, 0x00, 0x00};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readNullableString(), std::nullopt);
    EXPECT_EQ(reader.readNullableString(), std::string_view{});
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, ReadsNullableStringByUtf8ByteLength) {
    const std::uint8_t data[]{0x00, 0x05, 'c', 'a', 'f', 0xc3, 0xa9, 0x00, 0x2a};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readNullableString(), "café");
    EXPECT_EQ(reader.readInt16(), 42);
}

TEST(BinaryReader, RejectsIncompleteNullableStringsWithoutAdvancing) {
    const std::uint8_t prefix[]{0x00};
    protocol::BinaryReader shortPrefix(prefix);
    EXPECT_THROW(shortPrefix.readNullableString(), std::out_of_range);
    EXPECT_EQ(shortPrefix.remaining(), 1);

    const std::uint8_t data[]{0x00, 0x03, 'A', 'B'};
    protocol::BinaryReader shortPayload(data);
    EXPECT_THROW(shortPayload.readNullableString(), std::out_of_range);
    EXPECT_EQ(shortPayload.remaining(), 4);
}

TEST(BinaryReader, RejectsInvalidNullableStringLengthWithoutAdvancing) {
    const std::uint8_t data[]{0xff, 0xfe};
    protocol::BinaryReader reader(data);

    EXPECT_THROW(reader.readNullableString(), std::invalid_argument);
    EXPECT_EQ(reader.remaining(), 2);
}

TEST(BinaryReader, ReadsSingleByteUnsignedVarints) {
    const std::uint8_t data[]{0x00, 0x01, 0x7f};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readUnsignedVarint(), 0u);
    EXPECT_EQ(reader.readUnsignedVarint(), 1u);
    EXPECT_EQ(reader.readUnsignedVarint(), 127u);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, ReadsConsecutiveMultiByteUnsignedVarints) {
    const std::uint8_t data[]{0x80, 0x01, 0xac, 0x02, 0xff, 0xff, 0xff, 0xff, 0x0f, 0x00, 0x2a};
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readUnsignedVarint(), 128u);
    EXPECT_EQ(reader.readUnsignedVarint(), 300u);
    EXPECT_EQ(reader.readUnsignedVarint(), UINT32_MAX);
    EXPECT_EQ(reader.readInt16(), 42);
}

TEST(BinaryReader, RejectsIncompleteUnsignedVarintsWithoutAdvancing) {
    protocol::BinaryReader empty({});
    EXPECT_THROW(empty.readUnsignedVarint(), std::out_of_range);

    const std::uint8_t data[]{0x01, 0x80, 0x80, 0x80, 0x80};
    protocol::BinaryReader reader(data);
    EXPECT_EQ(reader.readUnsignedVarint(), 1u);
    EXPECT_THROW(reader.readUnsignedVarint(), std::out_of_range);
    EXPECT_EQ(reader.remaining(), 4);
}

TEST(BinaryReader, RejectsOverflowingUnsignedVarintsWithoutAdvancing) {
    const std::uint8_t overflow[]{0x80, 0x80, 0x80, 0x80, 0x10};
    protocol::BinaryReader tooLarge(overflow);
    EXPECT_THROW(tooLarge.readUnsignedVarint(), std::invalid_argument);
    EXPECT_EQ(tooLarge.remaining(), 5);

    const std::uint8_t continuation[]{0x80, 0x80, 0x80, 0x80, 0x80, 0x00};
    protocol::BinaryReader tooLong(continuation);
    EXPECT_THROW(tooLong.readUnsignedVarint(), std::invalid_argument);
    EXPECT_EQ(tooLong.remaining(), 6);
}

TEST(BinaryReader, SkipsEmptyTaggedFields) {
    const std::uint8_t data[]{0x00, 0x00, 0x2a};
    protocol::BinaryReader reader(data);

    reader.skipTaggedFields();

    EXPECT_EQ(reader.readInt16(), 42);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, SkipsTaggedFieldAndLeavesNextValueUnread) {
    const std::uint8_t data[]{0x01, 0x03, 0x02, 0xaa, 0xbb, 0x00, 0x2a};
    protocol::BinaryReader reader(data);

    reader.skipTaggedFields();

    EXPECT_EQ(reader.readInt16(), 42);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, RejectsTruncatedTaggedFieldsWithoutAdvancing) {
    const std::uint8_t data[]{0x02, 0x00, 0x00, 0x80, 0x01, 0x02, 0xaa, 0xbb};
    for (std::size_t length = 0; length < sizeof(data); ++length) {
        SCOPED_TRACE(length);
        protocol::BinaryReader reader(std::span{data}.first(length));

        EXPECT_THROW(reader.skipTaggedFields(), std::out_of_range);
        EXPECT_EQ(reader.remaining(), length);
    }
}

TEST(BinaryReader, RejectsDuplicateAndDescendingTaggedFieldIdsWithoutAdvancing) {
    for (std::uint8_t secondId : {1, 2}) {
        const std::uint8_t data[]{0x02, 0x02, 0x00, secondId, 0x00};
        protocol::BinaryReader reader(data);

        EXPECT_THROW(reader.skipTaggedFields(), std::invalid_argument);
        EXPECT_EQ(reader.remaining(), sizeof(data));
    }
}

TEST(BinaryReader, RejectsTaggedFieldIdsAbove31BitsWithoutAdvancing) {
    const std::uint8_t data[]{0x01, 0x80, 0x80, 0x80, 0x80, 0x08, 0x00};
    protocol::BinaryReader reader(data);

    EXPECT_THROW(reader.skipTaggedFields(), std::invalid_argument);
    EXPECT_EQ(reader.remaining(), sizeof(data));
}

TEST(BinaryReader, SkipsMultipleTaggedFieldsWithMultiByteIdsAndLengths) {
    std::vector<std::uint8_t> data{0x02, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0x07, 0x80, 0x01};
    data.insert(data.end(), 128, 0xaa);
    data.push_back(0x2a);
    protocol::BinaryReader reader(data);

    reader.skipTaggedFields();

    EXPECT_EQ(reader.readUnsignedVarint(), 42u);
    EXPECT_EQ(reader.remaining(), 0);
}

TEST(BinaryReader, RejectsOverflowingTaggedFieldLengthWithoutAdvancing) {
    const std::uint8_t data[]{0x01, 0x00, 0x80, 0x80, 0x80, 0x80, 0x10};
    protocol::BinaryReader reader(data);

    EXPECT_THROW(reader.skipTaggedFields(), std::invalid_argument);
    EXPECT_EQ(reader.remaining(), sizeof(data));
}

TEST(BinaryReader, ReadsCompactStringsWithLengthPlusOne) {
    std::vector<std::uint8_t> data{1, 0x80, 1};
    data.insert(data.end(), 127, 'x');
    data.push_back(42);
    protocol::BinaryReader reader(data);

    EXPECT_EQ(reader.readCompactString(), "");
    EXPECT_EQ(reader.readCompactString(), std::string(127, 'x'));
    EXPECT_EQ(reader.remaining(), 1);
}

TEST(BinaryReader, RejectsInvalidCompactStringsWithoutAdvancing) {
    const std::uint8_t nullString[]{0};
    const std::uint8_t truncated[]{3, 'a'};
    const std::uint8_t tooLong[]{0x81, 0x80, 0x02};
    protocol::BinaryReader nullReader(nullString);
    protocol::BinaryReader shortReader(truncated);
    protocol::BinaryReader longReader(tooLong);

    EXPECT_THROW(nullReader.readCompactString(), std::invalid_argument);
    EXPECT_THROW(shortReader.readCompactString(), std::out_of_range);
    EXPECT_THROW(longReader.readCompactString(), std::invalid_argument);
    EXPECT_EQ(nullReader.remaining(), sizeof(nullString));
    EXPECT_EQ(shortReader.remaining(), sizeof(truncated));
    EXPECT_EQ(longReader.remaining(), sizeof(tooLong));
}

TEST(BinaryReader, ReadsByteInt64AndBoundedByteViews) {
    const std::uint8_t data[]{0xff, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    protocol::BinaryReader reader(data);
    EXPECT_EQ(reader.readByte(), 0xff);
    EXPECT_EQ(reader.readInt64(), 0x0102030405060708LL);
    EXPECT_THROW(reader.readInt64(), std::out_of_range);
    EXPECT_THROW(reader.readBytes(3), std::out_of_range);
    EXPECT_EQ(reader.remaining(), 2u);
    EXPECT_EQ(reader.readBytes(2).data(), data + 9);
    EXPECT_EQ(reader.remaining(), 0u);
}

TEST(BinaryReader, DecodesSignedKafkaVarints) {
    const std::uint8_t data[]{0,    1,    2,    0xc8, 1,    0xff, 0xff, 0xff, 0xff, 0x0f,
                              0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1};
    protocol::BinaryReader reader(data);
    EXPECT_EQ(reader.readVarint(), 0);
    EXPECT_EQ(reader.readVarint(), -1);
    EXPECT_EQ(reader.readVarint(), 1);
    EXPECT_EQ(reader.readVarlong(), 100);
    EXPECT_EQ(reader.readVarint(), INT32_MIN);
    EXPECT_EQ(reader.readVarlong(), INT64_MIN);
    EXPECT_EQ(reader.remaining(), 0u);
}

TEST(BinaryReader, RejectsInvalidVarlongsWithoutAdvancing) {
    const std::uint8_t bytes[]{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 2};
    protocol::BinaryReader truncated(std::span{bytes}.first(9));
    EXPECT_THROW(truncated.readVarlong(), std::out_of_range);
    EXPECT_EQ(truncated.remaining(), 9u);
    protocol::BinaryReader overflow(bytes);
    EXPECT_THROW(overflow.readVarlong(), std::invalid_argument);
    EXPECT_EQ(overflow.remaining(), 10u);
}
