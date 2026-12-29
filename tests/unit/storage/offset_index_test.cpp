#include "storage/offset_index.hpp"

#include <gtest/gtest.h>

#include <stdexcept>

TEST(OffsetIndex, SamplesBatchStartsByByteDistance) {
    storage::OffsetIndex index(100);
    index.add(10, 0);
    index.add(12, 99);
    index.add(15, 200);
    index.add(16, 300);
    EXPECT_EQ(index.lookup(14).position, 0);
    EXPECT_EQ(index.lookup(15).position, 200);
    EXPECT_EQ(index.lookup(16).position, 300);
    EXPECT_EQ(index.lookup(17).baseOffset, 16);
}

TEST(OffsetIndex, RollbackOnlyRemovesTheFailedBatch) {
    storage::OffsetIndex index(100);
    index.add(0, 0);
    index.add(2, 120);
    index.add(4, 190);
    index.rollback(190);
    EXPECT_EQ(index.lookup(4).position, 120);
    index.rollback(120);
    EXPECT_EQ(index.lookup(2).position, 0);
    index.rollback(0);
    EXPECT_THROW((void)index.lookup(0), std::out_of_range);
}
