#include "protocol/request_handler.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <span>
#include <stdexcept>
#include <vector>

using Bytes = std::vector<std::uint8_t>;

TEST(ResponseHeader, AddsTagsOnlyForFlexibleApisOtherThanApiVersions) {
    const auto encode = [](protocol::RequestHeader request) {
        protocol::BinaryWriter writer;
        protocol::encodeResponseHeader(writer, request);
        return Bytes(writer.data().begin(), writer.data().end());
    };
    EXPECT_EQ(encode({3, 8, 42}), (Bytes{0, 0, 0, 42}));
    EXPECT_EQ(encode({3, 9, 42}), (Bytes{0, 0, 0, 42, 0}));
    EXPECT_EQ(encode({18, 3, 42}), (Bytes{0, 0, 0, 42}));
}

TEST(ApiVersions, AdvertisesOnlyImplementedVersionsInClassicResponses) {
    Bytes request{0, 18, 0, 0, 0x12, 0x34, 0x56, 0x78, 0xff, 0xff};
    Bytes expected{0x12, 0x34, 0x56, 0x78, 0, 0, 0, 0, 0, 1, 0, 18, 0, 0, 0, 4};
    EXPECT_EQ(protocol::handleRequest(request), expected);

    expected.insert(expected.end(), 4, 0);
    request[3] = 1;
    EXPECT_EQ(protocol::handleRequest(request), expected);
    request[3] = 2;
    EXPECT_EQ(protocol::handleRequest(request), expected);
}

TEST(ApiVersions, SkipsUnknownTagsAndEncodesFlexibleResponses) {
    Bytes request{0,    18, 0,   3,   0xff, 0xff, 0xff, 0xff, 0,   0, 1, 2, 1,
                  0xaa, 4,  'a', '-', 'b',  4,    '1',  '.',  '0', 1, 5, 1, 0xbb};
    const Bytes expected{0xff, 0xff, 0xff, 0xff, 0, 0, 2, 0, 18, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0};
    EXPECT_EQ(protocol::handleRequest(request), expected);
    request[3] = 4;
    EXPECT_EQ(protocol::handleRequest(request), expected);
}

TEST(ApiVersions, RepliesInVersionZeroFormatForUnsupportedVersions) {
    const Bytes request{0, 18, 0, 5, 0, 0, 0, 42, 0xff, 0xff, 0, 0xff};
    const Bytes expected{0, 0, 0, 42, 0, 35, 0, 0, 0, 1, 0, 18, 0, 0, 0, 4};
    EXPECT_EQ(protocol::handleRequest(request), expected);
}

TEST(ApiVersions, ReportsInvalidClientSoftwareIdentifiers) {
    Bytes request{0, 18, 0, 3, 0, 0, 0, 1, 0, 0, 0, 2, 'a', 2, '1', 0};
    const Bytes expected{0, 0, 0, 1, 0, 42, 1, 0, 0, 0, 0, 0};
    request[12] = '-';
    EXPECT_EQ(protocol::handleRequest(request), expected);
    request[12] = 'a';
    request[14] = '_';
    EXPECT_EQ(protocol::handleRequest(request), expected);
}

TEST(ApiVersions, RejectsIncompleteBodiesAndTrailingData) {
    Bytes request{0, 18, 0, 3, 0, 0, 0, 1, 0, 0, 0, 2, 'a', 2, '1', 0};
    for (std::size_t length = 11; length < request.size(); ++length) {
        EXPECT_THROW(protocol::handleRequest(std::span{request}.first(length)), std::out_of_range);
    }
    request.push_back(0);
    EXPECT_THROW(protocol::handleRequest(request), std::invalid_argument);
    request[3] = 0;
    EXPECT_THROW(protocol::handleRequest(request), std::invalid_argument);
}

TEST(RequestHandler, RejectsUnimplementedApis) {
    const Bytes metadata{0, 3, 0, 0, 0, 0, 0, 1, 0, 0};
    EXPECT_THROW(protocol::handleRequest(metadata), std::invalid_argument);
}
