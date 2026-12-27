#include "storage/partition_log.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <stdexcept>
#include <vector>

using storage::PartitionLog;
using Bytes = std::vector<std::uint8_t>;

TEST(PartitionLog, EmptyLogStartsAtOffsetZero) {
    const PartitionLog log;

    EXPECT_EQ(log.endOffset(), 0);
    EXPECT_TRUE(log.read(0, 100).empty());
    EXPECT_THROW((void)log.read(-1, 100), std::out_of_range);
    EXPECT_THROW((void)log.read(1, 100), std::out_of_range);
}

TEST(PartitionLog, AssignsOffsetsPerRecordAndPreservesAppendOrder) {
    PartitionLog log;
    EXPECT_EQ(log.append({0xab, 0x00, 0xff}, 2), 0);
    EXPECT_EQ(log.append({0x11}, 1), 2);
    EXPECT_EQ(log.endOffset(), 3);

    const auto batches = log.read(0, 100);
    ASSERT_EQ(batches.size(), 2);
    EXPECT_EQ(batches[0].baseOffset, 0);
    EXPECT_EQ(batches[0].recordCount, 2);
    EXPECT_EQ(batches[0].bytes, (Bytes{0xab, 0x00, 0xff}));
    EXPECT_EQ(batches[1].baseOffset, 2);
    EXPECT_EQ(batches[1].recordCount, 1);
    EXPECT_EQ(batches[1].bytes, (Bytes{0x11}));
}

TEST(PartitionLog, ReplaysFromInsideABatchWithoutAdvancingOtherReaders) {
    PartitionLog log;
    log.append({1}, 3);
    log.append({2}, 2);
    log.append({3}, 1);

    const auto fromMiddle = log.read(4, 100);
    ASSERT_EQ(fromMiddle.size(), 2);
    EXPECT_EQ(fromMiddle.front().baseOffset, 3);
    EXPECT_EQ(log.read(3, 100).size(), 2);
    EXPECT_EQ(log.read(5, 100).size(), 1);
    EXPECT_EQ(log.read(0, 100).size(), 3);
    EXPECT_TRUE(log.read(6, 100).empty());
    EXPECT_THROW((void)log.read(7, 100), std::out_of_range);
}

TEST(PartitionLog, KeepsWholeBatchesWithinTheReadBudget) {
    PartitionLog log;
    log.append({1, 2}, 1);
    log.append({3, 4, 5}, 1);
    log.append({6}, 1);

    EXPECT_TRUE(log.read(0, 0).empty());
    EXPECT_EQ(log.read(0, 4).size(), 1);
    EXPECT_EQ(log.read(0, 5).size(), 2);
    EXPECT_EQ(log.read(1, 4).size(), 2);
}

TEST(PartitionLog, ReturnsAnOversizedFirstBatchSoAReaderCanProgress) {
    PartitionLog log;
    log.append({1, 2, 3}, 2);
    log.append({4}, 1);

    const auto batches = log.read(1, 1);
    ASSERT_EQ(batches.size(), 1);
    EXPECT_EQ(batches.front().bytes, (Bytes{1, 2, 3}));
}

TEST(PartitionLog, RejectedBatchesDoNotConsumeOffsets) {
    PartitionLog log;
    log.append({1}, 1);

    EXPECT_THROW(log.append({}, 1), std::invalid_argument);
    EXPECT_THROW(log.append({2}, 0), std::invalid_argument);
    EXPECT_THROW(log.append({2}, -1), std::invalid_argument);
    EXPECT_EQ(log.append({3}, 1), 1);
    EXPECT_EQ(log.read(0, 100).size(), 2);
}

TEST(PartitionLog, Uses64BitOffsets) {
    PartitionLog log;
    log.append({1}, INT32_MAX);
    log.append({2}, 1);
    constexpr std::int64_t next = std::int64_t{INT32_MAX} + 1;
    EXPECT_EQ(log.append({3}, 1), next);
    const auto batches = log.read(next, 100);
    ASSERT_EQ(batches.size(), 1);
    EXPECT_EQ(batches.front().baseOffset, next);
}
