#include "../batches.hpp"
#include "../temp_dir.hpp"
#include "storage/partition_log.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <stdexcept>

using samples::prices;
using samples::tombstone;
using storage::PartitionLog;

TEST(PartitionLog, EmptyLogStartsAtOffsetZero) {
    TempDir dir;
    const PartitionLog log(dir.path);

    EXPECT_EQ(log.endOffset(), 0);
    EXPECT_TRUE(log.read(0, 100).empty());
    EXPECT_THROW((void)log.read(-1, 100), std::out_of_range);
    EXPECT_THROW((void)log.read(1, 100), std::out_of_range);
}

TEST(PartitionLog, AssignsOffsetsPerRecordAndPreservesAppendOrder) {
    TempDir dir;
    PartitionLog log(dir.path);
    EXPECT_EQ(log.append(prices, 2), 0);
    EXPECT_EQ(log.append(tombstone, 1), 2);
    EXPECT_EQ(log.endOffset(), 3);

    const auto batches = log.read(0, 1024);
    ASSERT_EQ(batches.size(), 2);
    EXPECT_EQ(batches[0].baseOffset, 0);
    EXPECT_EQ(batches[0].recordCount, 2);
    EXPECT_EQ(batches[0].bytes, prices);
    EXPECT_EQ(batches[1].baseOffset, 2);
    EXPECT_EQ(batches[1].recordCount, 1);
    auto assigned = tombstone;
    assigned[7] = 2;
    EXPECT_EQ(batches[1].bytes, assigned);
}

TEST(PartitionLog, ReplaysFromInsideABatchWithoutAdvancingOtherReaders) {
    TempDir dir;
    PartitionLog log(dir.path);
    log.append(prices, 2);
    log.append(prices, 2);
    log.append(tombstone, 1);

    const auto fromMiddle = log.read(3, 1024);
    ASSERT_EQ(fromMiddle.size(), 2);
    EXPECT_EQ(fromMiddle.front().baseOffset, 2);
    EXPECT_EQ(log.read(2, 1024).size(), 2);
    EXPECT_EQ(log.read(4, 1024).size(), 1);
    EXPECT_EQ(log.read(0, 1024).size(), 3);
    EXPECT_TRUE(log.read(5, 1024).empty());
    EXPECT_THROW((void)log.read(6, 1024), std::out_of_range);
}

TEST(PartitionLog, KeepsWholeBatchesWithinTheReadBudget) {
    TempDir dir;
    PartitionLog log(dir.path);
    log.append(prices, 2);
    log.append(tombstone, 1);
    log.append(tombstone, 1);

    const auto two = prices.size() + tombstone.size();
    EXPECT_TRUE(log.read(0, 0).empty());
    EXPECT_EQ(log.read(0, two - 1).size(), 1);
    EXPECT_EQ(log.read(0, two).size(), 2);
    EXPECT_EQ(log.read(2, two).size(), 2);
}

TEST(PartitionLog, ReturnsAnOversizedFirstBatchSoAReaderCanProgress) {
    TempDir dir;
    PartitionLog log(dir.path);
    log.append(prices, 2);
    log.append(tombstone, 1);

    const auto batches = log.read(1, 1);
    ASSERT_EQ(batches.size(), 1);
    EXPECT_EQ(batches.front().bytes, prices);
}

TEST(PartitionLog, RejectedBatchesDoNotConsumeOffsets) {
    TempDir dir;
    PartitionLog log(dir.path);
    log.append(tombstone, 1);

    EXPECT_THROW(log.append({}, 1), std::invalid_argument);
    EXPECT_THROW(log.append(prices, 0), std::invalid_argument);
    EXPECT_THROW(log.append(prices, -1), std::invalid_argument);
    EXPECT_EQ(log.append(prices, 2), 1);
    EXPECT_EQ(log.read(0, 1024).size(), 2);
}

TEST(PartitionLog, Uses64BitOffsets) {
    TempDir dir;
    constexpr std::int64_t start = INT32_MAX;
    PartitionLog log(dir.path, 1024, start);
    EXPECT_THROW((void)log.read(start - 1, 1024), std::out_of_range);
    EXPECT_EQ(log.append(tombstone, 1), start);
    EXPECT_EQ(log.append(prices, 2), start + 1);
    const auto batches = log.read(start + 1, 1024);
    ASSERT_EQ(batches.size(), 1);
    EXPECT_EQ(batches.front().baseOffset, start + 1);
}

TEST(PartitionLog, RestoresBatchesAndNextOffsetAfterReopen) {
    TempDir dir;
    {
        PartitionLog log(dir.path);
        EXPECT_EQ(log.append(prices, 2), 0);
        EXPECT_EQ(log.append(tombstone, 1), 2);
    }
    PartitionLog reopened(dir.path);
    EXPECT_EQ(reopened.endOffset(), 3);
    const auto batches = reopened.read(1, 1024);
    ASSERT_EQ(batches.size(), 2);
    EXPECT_EQ(batches[0].bytes, prices);
    auto second = tombstone;
    second[7] = 2;
    EXPECT_EQ(batches[1].bytes, second);
    EXPECT_EQ(reopened.append(prices, 2), 3);
}

TEST(PartitionLog, RejectsBatchesThatWouldExceedTheReopenLimit) {
    TempDir dir;
    {
        PartitionLog log(dir.path, tombstone.size());
        EXPECT_THROW(log.append(prices, 2), std::length_error);
        EXPECT_EQ(log.append(tombstone, 1), 0);
    }
    const PartitionLog reopened(dir.path, tombstone.size());
    EXPECT_EQ(reopened.endOffset(), 1);
}

TEST(PartitionLog, RecoversAtEveryCutInTheLastBatch) {
    TempDir dir;
    const auto path = dir.path / "00000000000000000000.log";
    {
        PartitionLog log(dir.path);
        log.append(tombstone, 1);
        log.append(prices, 2);
    }

    const auto validSize = std::filesystem::file_size(path);
    for (std::size_t cut = 1; cut < prices.size(); ++cut) {
        SCOPED_TRACE(cut);
        {
            PartitionLog log(dir.path);
            ASSERT_EQ(log.append(prices, 2), 3);
        }
        std::filesystem::resize_file(path, validSize + cut);
        PartitionLog recovered(dir.path);
        ASSERT_EQ(std::filesystem::file_size(path), validSize);
        ASSERT_EQ(recovered.endOffset(), 3);
        const auto batches = recovered.read(0, 1024);
        ASSERT_EQ(batches.size(), 2);
        EXPECT_EQ(batches[0].bytes, tombstone);
        EXPECT_EQ(batches[1].baseOffset, 1);
    }
}
