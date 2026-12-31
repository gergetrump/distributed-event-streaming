#include "../temp_dir.hpp"
#include "protocol/binary_writer.hpp"
#include "protocol/record_batch.hpp"
#include "storage/producer_id_allocator.hpp"

#include <gtest/gtest.h>

#include <filesystem>
#include <stdexcept>

namespace {

void writeLimit(const std::filesystem::path &dataDir, std::int64_t limit) {
    storage::PartitionLog log(dataDir / "internal" / "producer-ids");
    protocol::BinaryWriter value;
    value.writeInt64(limit);
    log.append(protocol::encodeSingleRecordBatch({{}, value.data()}), 1);
}

TEST(ProducerIdAllocator, NeverWrapsAtTheEndOfTheIdRange) {
    TempDir dir;
    writeLimit(dir.path, INT64_MAX - 1);
    {
        storage::ProducerIdAllocator ids(dir.path);
        EXPECT_EQ(ids.allocate(), INT64_MAX - 1);
        EXPECT_THROW((void)ids.allocate(), std::overflow_error);
    }
    storage::ProducerIdAllocator restarted(dir.path);
    EXPECT_THROW((void)restarted.allocate(), std::overflow_error);
}

TEST(ProducerIdAllocator, RejectsInvalidReservationInsteadOfStartingOver) {
    TempDir dir;
    writeLimit(dir.path, -1);
    EXPECT_THROW(storage::ProducerIdAllocator{dir.path}, std::runtime_error);
}

TEST(ProducerIdAllocator, RejectsAReservationThatMovesTheLimitBackwards) {
    TempDir dir;
    writeLimit(dir.path, 1000);
    writeLimit(dir.path, 500);
    EXPECT_THROW(storage::ProducerIdAllocator{dir.path}, std::runtime_error);
}

} // namespace
