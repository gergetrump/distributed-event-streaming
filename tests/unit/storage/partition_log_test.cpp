#include "../batches.hpp"
#include "../temp_dir.hpp"
#include "storage/partition_log.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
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

TEST(PartitionLog, RollsOnlyWhenTheNextBatchWouldExceedTheLimit) {
    TempDir dir;
    const auto limit = prices.size() + tombstone.size();
    PartitionLog log(dir.path, 1024, 0, limit);
    EXPECT_EQ(log.append(prices, 2), 0);
    EXPECT_EQ(log.append(tombstone, 1), 2);
    const auto first = dir.path / "00000000000000000000.log";
    const auto second = dir.path / "00000000000000000003.log";
    EXPECT_EQ(std::filesystem::file_size(first), limit);
    EXPECT_FALSE(std::filesystem::exists(second));

    EXPECT_EQ(log.append(prices, 2), 3);
    EXPECT_EQ(std::filesystem::file_size(first), limit);
    EXPECT_EQ(std::filesystem::file_size(second), prices.size());
    EXPECT_EQ(log.endOffset(), 5);
}

TEST(PartitionLog, StoresAnOversizedBatchAloneWithoutCreatingAnEmptySegment) {
    TempDir dir;
    PartitionLog log(dir.path, 1024, 0, tombstone.size());
    EXPECT_EQ(log.append(prices, 2), 0);
    EXPECT_EQ(log.append(tombstone, 1), 2);
    EXPECT_EQ(std::filesystem::file_size(dir.path / "00000000000000000000.log"), prices.size());
    EXPECT_EQ(std::filesystem::file_size(dir.path / "00000000000000000002.log"), tombstone.size());
}

TEST(PartitionLog, SharesTheFetchBudgetAcrossSegments) {
    TempDir dir;
    PartitionLog log(dir.path, 1024, 0, prices.size());
    log.append(prices, 2);
    log.append(prices, 2);
    log.append(tombstone, 1);

    const auto all = log.read(1, 1024);
    ASSERT_EQ(all.size(), 3);
    EXPECT_EQ(all[0].baseOffset, 0);
    EXPECT_EQ(all[1].baseOffset, 2);
    EXPECT_EQ(all[2].baseOffset, 4);
    EXPECT_EQ(log.read(1, 1).size(), 1);
    EXPECT_EQ(log.read(1, 2 * prices.size() - 1).size(), 1);
    EXPECT_EQ(log.read(1, 2 * prices.size()).size(), 2);
    const auto second = log.read(2, 1);
    ASSERT_EQ(second.size(), 1);
    EXPECT_EQ(second.front().baseOffset, 2);
    EXPECT_TRUE(log.read(5, 1024).empty());
}

TEST(PartitionLog, ReopensSegmentsAndContinuesInTheLastOne) {
    TempDir dir;
    {
        PartitionLog log(dir.path, 1024, 0, prices.size());
        for (int i = 0; i < 6; ++i) {
            log.append(prices, 2);
        }
    }

    PartitionLog reopened(dir.path, 1024, 0, 2 * prices.size());
    EXPECT_EQ(reopened.endOffset(), 12);
    EXPECT_EQ(reopened.read(3, 1024).size(), 5);
    EXPECT_EQ(reopened.append(prices, 2), 12);
    EXPECT_EQ(std::filesystem::file_size(dir.path / "00000000000000000010.log"), 2 * prices.size());
}

TEST(PartitionLog, RejectsAZeroSegmentLimit) {
    TempDir dir;
    EXPECT_THROW(PartitionLog(dir.path, 1024, 0, 0), std::invalid_argument);
}

TEST(PartitionLog, LocatesEveryRecordBetweenIndexEntriesAfterRestart) {
    TempDir dir;
    constexpr std::int64_t start = INT32_MAX;
    auto check = [](const PartitionLog &log) {
        for (int i = 0; i < 180; ++i) {
            SCOPED_TRACE(i);
            const auto result = log.read(start + i, 1);
            ASSERT_EQ(result.size(), 1);
            const bool single = i % 3 == 2;
            EXPECT_EQ(result[0].baseOffset, start + (i / 3) * 3 + (single ? 2 : 0));
            EXPECT_EQ(result[0].recordCount, single ? 1 : 2);
            EXPECT_EQ(result[0].bytes.size(), single ? tombstone.size() : prices.size());
        }
        EXPECT_TRUE(log.read(start + 180, 1).empty());
    };
    {
        PartitionLog log(dir.path, 1024, start, 5000, 256);
        for (int i = 0; i < 60; ++i) {
            log.append(prices, 2);
            log.append(tombstone, 1);
        }
        check(log);
    }
    PartitionLog reopened(dir.path, 1024, start, 5000, 4096);
    check(reopened);
    EXPECT_EQ(reopened.append(prices, 2), start + 180);
}

TEST(PartitionLog, RejectsAZeroIndexInterval) {
    TempDir dir;
    EXPECT_THROW(PartitionLog(dir.path, 1024, 0, 4096, 0), std::invalid_argument);
    EXPECT_TRUE(std::filesystem::is_empty(dir.path));
}

TEST(PartitionLog, RejectsAnInconsistentRecordCountDuringLookup) {
    TempDir dir;
    PartitionLog log(dir.path);
    log.append(prices, 2);
    log.append(tombstone, 1);
    {
        std::fstream file(dir.path / "00000000000000000000.log",
                          std::ios::binary | std::ios::in | std::ios::out);
        file.seekp(60);
        file.put(3);
        ASSERT_TRUE(file);
    }
    EXPECT_THROW((void)log.read(2, 1), std::runtime_error);
}

TEST(PartitionLog, PreservesBatchesAcrossReadBufferBoundaries) {
    TempDir dir;
    PartitionLog log(dir.path, 1024, 0, 16384, 8192);
    for (int i = 0; i < 36; ++i) {
        log.append(prices, 2);
    }
    for (int i = 0; i < 9; ++i) {
        log.append(tombstone, 1);
    }
    // The next batch starts at byte 4014 and ends beyond the 4 KiB read buffer.
    log.append(prices, 2);
    log.append(tombstone, 1);
    auto expected = prices;
    expected[7] = 81;
    const auto both = log.read(82, 1024);
    ASSERT_EQ(both.size(), 2);
    EXPECT_EQ(both[0].bytes, expected);
    EXPECT_EQ(both[1].baseOffset, 83);
    const auto last = log.read(83, 1);
    ASSERT_EQ(last.size(), 1);
    EXPECT_EQ(last[0].baseOffset, 83);
}

TEST(PartitionLog, RetentionRemovesOldestSegmentsWithoutRenumbering) {
    TempDir dir;
    PartitionLog log(dir.path, {.segmentBytes = 100, .retentionBytes = 186});
    log.append(prices, 2);
    log.append(prices, 2);
    EXPECT_EQ(log.startOffset(), 0);
    EXPECT_EQ(log.append(prices, 2), 4);

    EXPECT_FALSE(std::filesystem::exists(dir.path / "00000000000000000000.log"));
    EXPECT_EQ(log.startOffset(), 2);
    EXPECT_EQ(log.endOffset(), 6);
    EXPECT_THROW((void)log.read(1, 100), std::out_of_range);
    const auto kept = log.read(2, 1024);
    ASSERT_EQ(kept.size(), 2);
    EXPECT_EQ(kept.front().baseOffset, 2);
    EXPECT_EQ(kept.back().baseOffset, 4);
    EXPECT_TRUE(log.read(6, 100).empty());
}

TEST(PartitionLog, RetentionPreservesOffsetsAcrossRestartEvenWhenDisabledLater) {
    TempDir dir;
    {
        PartitionLog log(dir.path, {.segmentBytes = 100, .retentionBytes = 1});
        log.append(prices, 2);
        log.append(tombstone, 1);
        ASSERT_EQ(log.startOffset(), 2);
        ASSERT_EQ(log.read(2, 1024).size(), 1);
    }
    PartitionLog reopened(dir.path);
    EXPECT_EQ(reopened.startOffset(), 2);
    EXPECT_THROW((void)reopened.read(0, 1024), std::out_of_range);
    EXPECT_EQ(reopened.append(prices, 2), 3);
    EXPECT_EQ(reopened.read(2, 1024).size(), 2);
}

TEST(PartitionLog, LowerLimitOnRestartRemovesMultipleSegmentsAndKeepsTheActiveOne) {
    TempDir dir;
    {
        PartitionLog log(dir.path, {.segmentBytes = 100});
        for (int i = 0; i < 4; ++i) {
            log.append(prices, 2);
        }
    }

    PartitionLog log(dir.path, {.retentionBytes = 100});
    EXPECT_EQ(log.startOffset(), 6);
    EXPECT_EQ(log.endOffset(), 8);
    EXPECT_FALSE(std::filesystem::exists(dir.path / "00000000000000000004.log"));
    EXPECT_EQ(log.append(prices, 2), 8);
    EXPECT_EQ(log.startOffset(), 6);
    EXPECT_EQ(log.read(6, 1024).size(), 2);
}

TEST(PartitionLog, RejectsZeroRetentionBeforeOpeningTheLog) {
    TempDir dir;
    EXPECT_THROW(PartitionLog(dir.path, {.retentionBytes = 0}), std::invalid_argument);
    EXPECT_TRUE(std::filesystem::is_empty(dir.path));
}

TEST(PartitionLog, RetentionChecksAppendsBetweenRolls) {
    TempDir dir;
    PartitionLog log(dir.path, {.segmentBytes = 186, .retentionBytes = 279});
    for (int i = 0; i < 3; ++i) {
        log.append(prices, 2);
    }
    EXPECT_EQ(log.startOffset(), 0);
    EXPECT_EQ(log.append(prices, 2), 6);
    EXPECT_EQ(log.startOffset(), 4);
    EXPECT_EQ(log.read(5, 1024).size(), 2);
}
