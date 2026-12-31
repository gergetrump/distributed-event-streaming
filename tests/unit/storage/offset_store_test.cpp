#include "../temp_dir.hpp"
#include "protocol/record_batch.hpp"
#include "storage/offset_store.hpp"

#include <gtest/gtest.h>

#include <filesystem>
#include <stdexcept>
#include <string>
#include <system_error>

using storage::OffsetStore;

TEST(OffsetStore, RecoversTheLastCommitEvenAfterARewind) {
    TempDir dir;
    {
        OffsetStore store(dir.path);
        EXPECT_FALSE(store.fetch("analytics", "prices", 0).has_value());
        store.commit("analytics", "prices", 0, 500);
        EXPECT_EQ(store.fetch("analytics", "prices", 0), 500);
        store.commit("analytics", "prices", 0, 0);
        EXPECT_EQ(store.fetch("analytics", "prices", 0), 0);
    }
    const OffsetStore reopened(dir.path);
    EXPECT_EQ(reopened.fetch("analytics", "prices", 0), 0);
}

TEST(OffsetStore, KeepsIndependentPositionsWhenTopicRetentionWouldExpireThem) {
    TempDir dir;
    const storage::LogConfig config{.segmentBytes = 1, .retentionBytes = 1};
    {
        OffsetStore store(dir.path, config);
        store.commit("quiet", "prices", 0, 5'000'000'000);
        store.commit("busy", "prices", 0, 42);
        store.commit("busy", "prices", 1, 21);
        store.commit("busy", "trades", 0, 17);
        store.commit("busy", "prices", 0, 50);
        EXPECT_EQ(store.fetch("quiet", "prices", 0), 5'000'000'000);
    }
    const OffsetStore reopened(dir.path, config);
    EXPECT_EQ(reopened.fetch("quiet", "prices", 0), 5'000'000'000);
    EXPECT_EQ(reopened.fetch("busy", "prices", 0), 50);
    EXPECT_EQ(reopened.fetch("busy", "prices", 1), 21);
    EXPECT_EQ(reopened.fetch("busy", "trades", 0), 17);
    EXPECT_FALSE(reopened.fetch("quiet", "trades", 0).has_value());
}

TEST(OffsetStore, RejectsInvalidCommitsWithoutChangingTheLastPosition) {
    TempDir dir;
    {
        OffsetStore store(dir.path);
        store.commit("analytics", "prices", 0, 7);
        EXPECT_THROW(store.commit("analytics", "prices", 0, -1), std::invalid_argument);
        EXPECT_THROW(store.commit("analytics", "prices", -1, 0), std::invalid_argument);
        EXPECT_THROW(store.commit("", "prices", 0, 0), std::invalid_argument);
        EXPECT_THROW(store.commit("analytics", "", 0, 0), std::invalid_argument);
        EXPECT_EQ(store.fetch("analytics", "prices", 0), 7);
    }
    const OffsetStore reopened(dir.path);
    EXPECT_EQ(reopened.fetch("analytics", "prices", 0), 7);
}

TEST(OffsetStore, RefusesAnUnrecognizedKeyEvenWithAValidBatchChecksum) {
    TempDir dir;
    {
        storage::PartitionLog internal(dir.path / "internal" / "__consumer_offsets-0");
        const std::uint8_t key[]{0, 1, 0, 1, 'g', 0, 1, 't', 0, 0, 0, 0};
        const std::uint8_t value[]{0, 0, 0, 0, 0, 0, 0, 5};
        internal.append(protocol::encodeSingleRecordBatch({key, value}), 1);
    }
    EXPECT_THROW(OffsetStore{dir.path}, std::invalid_argument);
}

TEST(OffsetStore, RefusesToLoseOlderGroupsWhenTheFirstSegmentIsMissing) {
    TempDir dir;
    {
        OffsetStore store(dir.path, {.segmentBytes = 1});
        store.commit("quiet", "prices", 0, 42);
        store.commit("busy", "prices", 0, 7);
    }
    ASSERT_TRUE(std::filesystem::remove(dir.path / "internal" / "__consumer_offsets-0" /
                                        "00000000000000000000.log"));
    EXPECT_THROW(OffsetStore{dir.path}, std::runtime_error);
}

TEST(OffsetStore, FailedRollLeavesTheLastCommitVisible) {
    TempDir dir;
    {
        OffsetStore store(dir.path, {.segmentBytes = 1});
        store.commit("analytics", "prices", 0, 7);
        const auto next =
            dir.path / "internal" / "__consumer_offsets-0" / "00000000000000000001.log";
        ASSERT_TRUE(std::filesystem::create_directory(next));
        EXPECT_THROW(store.commit("analytics", "prices", 0, 8), std::system_error);
        EXPECT_THROW(store.commit("other", "prices", 0, 1), std::system_error);
        EXPECT_FALSE(store.fetch("other", "prices", 0).has_value());
        EXPECT_EQ(store.fetch("analytics", "prices", 0), 7);
        std::filesystem::remove(next);
    }
    const OffsetStore reopened(dir.path);
    EXPECT_EQ(reopened.fetch("analytics", "prices", 0), 7);
}

TEST(OffsetStore, DiscardsOnlyAnInterruptedFinalCommit) {
    TempDir dir;
    {
        OffsetStore store(dir.path);
        store.commit("analytics", "prices", 0, 7);
        store.commit("analytics", "prices", 0, 8);
    }
    const auto path = dir.path / "internal" / "__consumer_offsets-0" / "00000000000000000000.log";
    std::filesystem::resize_file(path, std::filesystem::file_size(path) - 1);
    {
        OffsetStore store(dir.path);
        EXPECT_EQ(store.fetch("analytics", "prices", 0), 7);
        store.commit("analytics", "prices", 0, 9);
    }
    const OffsetStore reopened(dir.path);
    EXPECT_EQ(reopened.fetch("analytics", "prices", 0), 9);
}

TEST(OffsetStore, RecoversLongGroupNamesAcrossReadBoundaries) {
    TempDir dir;
    const std::string group(32767, 'g');
    {
        OffsetStore store(dir.path);
        store.commit(group, "prices", 0, 1);
        store.commit(group, "prices", 1, 2);
        store.commit(group, "prices", 0, 3);
    }
    const OffsetStore reopened(dir.path);
    EXPECT_EQ(reopened.fetch(group, "prices", 0), 3);
    EXPECT_EQ(reopened.fetch(group, "prices", 1), 2);
}
