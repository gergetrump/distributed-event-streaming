#include "network/frame.hpp"

#include <gtest/gtest.h>

TEST(FrameSize, AcceptsPositiveLengthsUpToTheLimit) {
    EXPECT_TRUE(network::validFrameSize(1, 32));
    EXPECT_TRUE(network::validFrameSize(32, 32));
}

TEST(FrameSize, RejectsEmptyAndOversizedFrames) {
    EXPECT_FALSE(network::validFrameSize(0, 32));
    EXPECT_FALSE(network::validFrameSize(33, 32));
}

TEST(FrameSize, EnforcesSignedKafkaLengthEvenWithALargerLimit) {
    EXPECT_TRUE(network::validFrameSize(INT32_MAX, UINT32_MAX));
    EXPECT_FALSE(network::validFrameSize(0x80000000u, UINT32_MAX));
    EXPECT_FALSE(network::validFrameSize(0xffffffffu, UINT32_MAX));
}
