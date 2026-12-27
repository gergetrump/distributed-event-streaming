#include "protocol/record_batch.hpp"
#include "storage/partition_log.hpp"

#include <crc32c/crc32c.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <vector>

namespace {

using Bytes = std::vector<std::uint8_t>;

// Captured from librdkafka 2.16.0 with compression disabled.
const Bytes prices{
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x51, 0x00, 0x00, 0x00, 0x00,
    0x02, 0x19, 0xe4, 0x4f, 0xa6, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x01, 0x93, 0xf6,
    0x0f, 0x06, 0x00, 0x00, 0x00, 0x01, 0x93, 0xf6, 0x0f, 0x06, 0x64, 0xff, 0xff, 0xff, 0xff, 0xff,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x02, 0x24, 0x00, 0x00,
    0x00, 0x06, 0x42, 0x54, 0x43, 0x0a, 0x36, 0x35, 0x30, 0x30, 0x30, 0x02, 0x02, 0x78, 0x02, 0x79,
    0x18, 0x00, 0xc8, 0x01, 0x02, 0x01, 0x0a, 0x36, 0x35, 0x30, 0x31, 0x30, 0x00};

const Bytes tombstone{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x3e, 0x00,
                      0x00, 0x00, 0x00, 0x02, 0x46, 0x68, 0x09, 0x8f, 0x00, 0x00, 0x00, 0x00, 0x00,
                      0x00, 0x00, 0x00, 0x01, 0x93, 0xf6, 0x0f, 0x06, 0x00, 0x00, 0x00, 0x01, 0x93,
                      0xf6, 0x0f, 0x06, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                      0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x01, 0x18, 0x00, 0x00, 0x00,
                      0x06, 0x42, 0x54, 0x43, 0x01, 0x02, 0x02, 0x78, 0x01};

void updateCrc(Bytes &bytes) {
    const auto crc = crc32c::Crc32c(bytes.data() + 21, bytes.size() - 21);
    for (int i = 0; i < 4; ++i) {
        bytes[17 + i] = static_cast<std::uint8_t>(crc >> (24 - 8 * i));
    }
}

TEST(RecordBatch, DecodesTwoPricesWithAHeaderAndANullKey) {
    const auto batch = protocol::decodeRecordBatch(prices);
    EXPECT_EQ(batch.recordCount, 2);
    EXPECT_EQ(batch.baseTimestamp, 1735000000000);
    EXPECT_EQ(batch.maxTimestamp, 1735000000100);
    EXPECT_EQ(batch.producerId, -1);
    EXPECT_EQ(batch.producerEpoch, -1);
    EXPECT_EQ(batch.baseSequence, -1);
}

TEST(RecordBatch, AcceptsNullValueAndNullHeaderValue) {
    const auto batch = protocol::decodeRecordBatch(tombstone);
    EXPECT_EQ(batch.recordCount, 1);
    EXPECT_EQ(batch.maxTimestamp, batch.baseTimestamp);
}

TEST(RecordBatch, ReadsProducerIdentityAndSequence) {
    auto bytes = prices;
    std::fill(bytes.begin() + 43, bytes.begin() + 57, 0);
    bytes[43] = 1;
    bytes[52] = 2;
    bytes[56] = 42;
    updateCrc(bytes);
    const auto batch = protocol::decodeRecordBatch(bytes);
    EXPECT_EQ(batch.producerId, 1LL << 56);
    EXPECT_EQ(batch.producerEpoch, 2);
    EXPECT_EQ(batch.baseSequence, 42);
}

TEST(RecordBatch, AllowsAnEarlierTimestampOnTheSecondRecord) {
    auto bytes = prices;
    bytes[82] = 0xc7; // ZigZag-encoded -100
    bytes[42] = 0;    // The first timestamp is now the maximum.
    updateCrc(bytes);
    const auto batch = protocol::decodeRecordBatch(bytes);
    EXPECT_EQ(batch.maxTimestamp, batch.baseTimestamp);
}

TEST(RecordBatch, RejectsTimestampOverflow) {
    auto bytes = prices;
    std::fill(bytes.begin() + 27, bytes.begin() + 43, 0xff);
    bytes[27] = bytes[35] = 0x7f;
    updateCrc(bytes);
    EXPECT_THROW((void)protocol::decodeRecordBatch(bytes), std::invalid_argument);
}

TEST(RecordBatch, RejectsTruncatedAndTrailingBytes) {
    for (std::size_t n = 0; n < prices.size(); ++n) {
        SCOPED_TRACE(n);
        EXPECT_THROW((void)protocol::decodeRecordBatch(std::span{prices}.first(n)),
                     std::invalid_argument);
    }
    auto bytes = prices;
    bytes.push_back(0);
    EXPECT_THROW((void)protocol::decodeRecordBatch(bytes), std::invalid_argument);
}

TEST(RecordBatch, RejectsCorruptedPayloadEvenWhenRecordLayoutIsValid) {
    auto bytes = prices;
    bytes[74] = '9';
    EXPECT_THROW((void)protocol::decodeRecordBatch(bytes), std::invalid_argument);
    updateCrc(bytes);
    EXPECT_EQ(protocol::decodeRecordBatch(bytes).recordCount, 2);
}

TEST(RecordBatch, RejectsInvalidProducerBatchesWithValidChecksums) {
    struct Change {
        std::size_t index;
        std::uint8_t value;
    };
    const Change changes[]{
        {7, 1},   // assigned base offset
        {16, 1},  // legacy format
        {22, 1},  // compressed
        {22, 16}, // transactional
        {22, 32}, // control batch
        {26, 2},  // last offset delta
        {42, 0},  // max timestamp
        {56, 1},  // invalid producer sequence
        {60, 0},  // empty batch
        {60, 3},  // wrong count
        {61, 1},  // negative record length
        {61, 34}, // short record
        {61, 38}, // extra bytes inside record
        {62, 1},  // record attributes
        {64, 2},  // first offset delta
        {65, 3},  // key length below -1
        {69, 60}, // oversized value
        {75, 1},  // negative header count
        {76, 1},  // null header key
        {78, 4},  // truncated header value
        {84, 0},  // repeated offset
        {92, 2},  // missing header
    };
    for (const auto [index, value] : changes) {
        SCOPED_TRACE(index);
        auto bytes = prices;
        bytes[index] = value;
        updateCrc(bytes);
        EXPECT_THROW((void)protocol::decodeRecordBatch(bytes), std::invalid_argument);
    }
}

TEST(RecordBatch, ChecksRecordCountAgainstContents) {
    auto bytes = prices;
    bytes[60] = 1;
    bytes[26] = 0;
    updateCrc(bytes);
    EXPECT_THROW((void)protocol::decodeRecordBatch(bytes), std::invalid_argument);
    bytes[60] = 3;
    bytes[26] = 2;
    updateCrc(bytes);
    EXPECT_THROW((void)protocol::decodeRecordBatch(bytes), std::invalid_argument);
}

TEST(RecordBatch, ValidatedCountsDrivePartitionOffsets) {
    storage::PartitionLog log;
    EXPECT_EQ(log.append(prices, protocol::decodeRecordBatch(prices).recordCount), 0);
    EXPECT_EQ(log.append(tombstone, protocol::decodeRecordBatch(tombstone).recordCount), 2);
    EXPECT_EQ(log.endOffset(), 3);
    const auto batches = log.read(1, 1024);
    ASSERT_EQ(batches.size(), 2u);
    EXPECT_EQ(batches[0].bytes, prices);
    EXPECT_EQ(batches[1].bytes, tombstone);
}

} // namespace
