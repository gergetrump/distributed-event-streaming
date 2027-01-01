#include "../batches.hpp"
#include "../temp_dir.hpp"
#include "protocol/request_handler.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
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
    protocol::BrokerMetadata broker{};
    Bytes request{0, 18, 0, 0, 0x12, 0x34, 0x56, 0x78, 0xff, 0xff};
    Bytes expected{0x12, 0x34, 0x56, 0x78, 0, 0, 0, 0,  0,  14, 0, 0, 0, 7,  0,  7,  0, 1, 0,
                   4,    0,    4,    0,    2, 0, 2, 0,  2,  0,  3, 0, 7, 0,  7,  0,  8, 0, 5,
                   0,    5,    0,    9,    0, 4, 0, 4,  0,  10, 0, 2, 0, 2,  0,  11, 0, 3, 0,
                   3,    0,    12,   0,    2, 0, 2, 0,  13, 0,  1, 0, 2, 0,  14, 0,  2, 0, 2,
                   0,    18,   0,    0,    0, 4, 0, 19, 0,  4,  0, 4, 0, 22, 0,  1,  0, 1};
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);

    expected.insert(expected.end(), 4, 0);
    request[3] = 1;
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
    request[3] = 2;
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
}

TEST(ApiVersions, SkipsUnknownTagsAndEncodesFlexibleResponses) {
    protocol::BrokerMetadata broker{};
    Bytes request{0,    18, 0,   3,   0xff, 0xff, 0xff, 0xff, 0,   0, 1, 2, 1,
                  0xaa, 4,  'a', '-', 'b',  4,    '1',  '.',  '0', 1, 5, 1, 0xbb};
    const Bytes expected{0xff, 0xff, 0xff, 0xff, 0,  0, 15, 0,  0, 0,  7, 0, 7,  0, 0,  1, 0,  4, 0,
                         4,    0,    0,    2,    0,  2, 0,  2,  0, 0,  3, 0, 7,  0, 7,  0, 0,  8, 0,
                         5,    0,    5,    0,    0,  9, 0,  4,  0, 4,  0, 0, 10, 0, 2,  0, 2,  0, 0,
                         11,   0,    3,    0,    3,  0, 0,  12, 0, 2,  0, 2, 0,  0, 13, 0, 1,  0, 2,
                         0,    0,    14,   0,    2,  0, 2,  0,  0, 18, 0, 0, 0,  4, 0,  0, 19, 0, 4,
                         0,    4,    0,    0,    22, 0, 1,  0,  1, 0,  0, 0, 0,  0, 0};
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
    request[3] = 4;
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
}

TEST(ApiVersions, RepliesInVersionZeroFormatForUnsupportedVersions) {
    protocol::BrokerMetadata broker{};
    const Bytes request{0, 18, 0, 5, 0, 0, 0, 42, 0xff, 0xff, 0, 0xff};
    const Bytes expected{0, 0, 0, 42, 0, 35, 0, 0, 0, 1, 0, 18, 0, 0, 0, 4};
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
}

TEST(ApiVersions, ReportsInvalidClientSoftwareIdentifiers) {
    protocol::BrokerMetadata broker{};
    Bytes request{0, 18, 0, 3, 0, 0, 0, 1, 0, 0, 0, 2, 'a', 2, '1', 0};
    const Bytes expected{0, 0, 0, 1, 0, 42, 1, 0, 0, 0, 0, 0};
    request[12] = '-';
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
    request[12] = 'a';
    request[14] = '_';
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
}

TEST(ApiVersions, RejectsIncompleteBodiesAndTrailingData) {
    protocol::BrokerMetadata broker{};
    Bytes request{0, 18, 0, 3, 0, 0, 0, 1, 0, 0, 0, 2, 'a', 2, '1', 0};
    for (std::size_t length = 11; length < request.size(); ++length) {
        EXPECT_THROW(protocol::handleRequest(std::span{request}.first(length), broker),
                     std::out_of_range);
    }
    request.push_back(0);
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request[3] = 0;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
}

TEST(CreateTopics, RejectsUnsupportedVersions) {
    protocol::BrokerMetadata broker{};
    const Bytes createTopics{0, 19, 0, 0, 0, 0, 0, 1, 0, 0};
    EXPECT_THROW(protocol::handleRequest(createTopics, broker), std::invalid_argument);
}

TEST(ListOffsets, EnforcesExactResponseFrameLimit) {
    protocol::BrokerMetadata broker{};
    const Bytes request{0,    2, 0, 2, 0,    0,    0,    1,    0,    0,    0xff, 0xff, 0xff,
                        0xff, 0, 0, 0, 0,    1,    0,    1,    'x',  0,    0,    0,    1,
                        0,    0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe};
    broker.maxFrameBytes = 41;
    EXPECT_EQ(protocol::handleRequest(request, broker).size(), 41);
    broker.maxFrameBytes = 40;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::length_error);
}

TEST(ListOffsets, RejectsMalformedOrUnsupportedRequests) {
    protocol::BrokerMetadata broker{};
    Bytes request{0, 2, 0, 2, 0, 0, 0, 1, 0, 0, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0};
    request[3] = 0;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request[3] = 2;
    request[13] = 0;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request[13] = 0xff;
    request[14] = 2;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request[14] = 0;
    request.back() = 1;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::out_of_range);
    request.back() = 0;
    request.push_back(0);
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
}

TEST(Metadata, EachConfiguredTopicKeepsItsOwnPartitionLog) {
    TempDir dir;
    protocol::BrokerMetadata broker{};
    broker.dataDir = dir.path;
    broker.addTopic("prices");
    broker.addTopic("trades");
    EXPECT_EQ(broker.topics.at("prices").append(samples::prices, 2), 0);
    EXPECT_EQ(broker.topics.at("trades").append(samples::tombstone, 1), 0);

    broker.addTopic("prices");
    EXPECT_EQ(broker.topics.size(), 2);
    EXPECT_EQ(broker.topics.at("prices").endOffset(), 2);
    EXPECT_EQ(broker.topics.at("trades").endOffset(), 1);
    EXPECT_THROW(broker.addTopic("bad/name"), std::invalid_argument);
    EXPECT_EQ(broker.topics.size(), 2);
}

TEST(Metadata, EmptyTopicArrayRequestsOnlyBrokerInformation) {
    TempDir dir;
    protocol::BrokerMetadata broker{9092, {}};
    broker.dataDir = dir.path;
    broker.addTopic("prices");
    const Bytes request{0, 3, 0, 7, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0};
    const Bytes expected{0,    0,    0,   42,  0,   0, 0, 0,    0,    0,    0,
                         1,    0,    0,   0,   1,   0, 9, '1',  '2',  '7',  '.',
                         '0',  '.',  '0', '.', '1', 0, 0, 0x23, 0x84, 0xff, 0xff,
                         0xff, 0xff, 0,   0,   0,   1, 0, 0,    0,    0};
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
}

TEST(Metadata, FiltersRequestedTopicsAndReportsErrorsPerTopic) {
    TempDir dir;
    protocol::BrokerMetadata broker{9092, {}};
    broker.dataDir = dir.path;
    broker.addTopic("btc");
    broker.addTopic("eth");
    const Bytes request{0, 3, 0, 7,   0, 0, 0,   1, 0, 0,   0,   0,   0,
                        3, 0, 1, 'x', 0, 1, '!', 0, 3, 'b', 't', 'c', 0};
    const auto response = protocol::handleRequest(request, broker);
    protocol::BinaryReader topics(response);
    EXPECT_EQ(topics.readInt32(), 1); // correlation ID
    EXPECT_EQ(topics.readInt32(), 0); // throttle time
    ASSERT_EQ(topics.readInt32(), 1); // broker count
    EXPECT_EQ(topics.readInt32(), 1);
    EXPECT_EQ(topics.readNullableString(), "127.0.0.1");
    EXPECT_EQ(topics.readInt32(), 9092);
    EXPECT_EQ(topics.readNullableString(), std::nullopt);
    EXPECT_EQ(topics.readNullableString(), std::nullopt);
    EXPECT_EQ(topics.readInt32(), 1); // controller
    EXPECT_EQ(topics.readInt32(), 3);
    EXPECT_EQ(topics.readInt16(), 3);
    EXPECT_EQ(topics.readNullableString(), "x");
    EXPECT_FALSE(topics.readBool());
    EXPECT_EQ(topics.readInt32(), 0);
    EXPECT_EQ(topics.readInt16(), 17);
    EXPECT_EQ(topics.readNullableString(), "!");
    EXPECT_FALSE(topics.readBool());
    EXPECT_EQ(topics.readInt32(), 0);
    EXPECT_EQ(topics.readInt16(), 0);
    EXPECT_EQ(topics.readNullableString(), "btc");
    EXPECT_FALSE(topics.readBool());
    EXPECT_EQ(topics.readInt32(), 1);
    EXPECT_EQ(topics.remaining(), 34);
}

TEST(Metadata, EnforcesFrameLimitWhenListingTopics) {
    TempDir dir;
    protocol::BrokerMetadata broker{9092, {}, 100};
    broker.dataDir = dir.path;
    broker.addTopic("btc");
    broker.addTopic("eth");
    const Bytes request{0, 3, 0, 7, 0, 0, 0, 1, 0, 0, 0xff, 0xff, 0xff, 0xff, 0};
    EXPECT_THROW(protocol::handleRequest(request, broker), std::length_error);
}

TEST(Metadata, ValidatesTopicNames) {
    EXPECT_TRUE(protocol::validTopicName("btc_USD-1.prices"));
    EXPECT_TRUE(protocol::validTopicName(std::string(249, 'x')));
    EXPECT_FALSE(protocol::validTopicName(std::string(250, 'x')));
    for (const auto name : {"", ".", "..", "btc/usd", "two words"}) {
        EXPECT_FALSE(protocol::validTopicName(name));
    }
}

TEST(Metadata, RejectsInvalidRequests) {
    protocol::BrokerMetadata broker{9092, {}};
    const Bytes header{0, 3, 0, 7, 0, 0, 0, 1, 0, 0};
    const Bytes invalidBodies[]{{0xff, 0xff, 0xff, 0xfe, 0},
                                {0, 0, 0, 1, 0xff, 0xff, 0},
                                {0, 0, 0, 0, 2},
                                {0, 0, 0, 0, 0, 0}};
    for (const auto &body : invalidBodies) {
        auto request = header;
        request.insert(request.end(), body.begin(), body.end());
        EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    }

    auto request = header;
    request.insert(request.end(), {0x7f, 0xff, 0xff, 0xff, 0});
    EXPECT_THROW(protocol::handleRequest(request, broker), std::out_of_range);
    request[3] = 8;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
}

TEST(FindCoordinator, RejectsMalformedRequestsAndUnsupportedVersions) {
    protocol::BrokerMetadata broker{};
    Bytes request{0, 10, 0, 2, 0, 0, 0, 1, 0, 0, 0, 1, 'g', 0};
    for (std::size_t length = 10; length < request.size(); ++length) {
        EXPECT_THROW(protocol::handleRequest(std::span{request}.first(length), broker),
                     std::out_of_range);
    }
    request.push_back(0);
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request.pop_back();
    request[3] = 1;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    const Bytes nullKey{0, 10, 0, 2, 0, 0, 0, 1, 0, 0, 0xff, 0xff, 0};
    EXPECT_THROW(protocol::handleRequest(nullKey, broker), std::invalid_argument);
}

TEST(FindCoordinator, RejectsEmptyGroupsAndUnsupportedTypesWithoutReturningABroker) {
    protocol::BrokerMetadata broker{9092, {}};
    const auto check = [&](Bytes body, std::int16_t error) {
        Bytes request{0, 10, 0, 2, 0, 0, 0, 42, 0, 0};
        request.insert(request.end(), body.begin(), body.end());
        const auto response = protocol::handleRequest(request, broker);
        protocol::BinaryReader reader(response);
        EXPECT_EQ(reader.readInt32(), 42);
        EXPECT_EQ(reader.readInt32(), 0);
        EXPECT_EQ(reader.readInt16(), error);
        EXPECT_EQ(reader.readNullableString(), std::nullopt);
        EXPECT_EQ(reader.readInt32(), -1);
        EXPECT_EQ(reader.readNullableString(), "");
        EXPECT_EQ(reader.readInt32(), -1);
        EXPECT_EQ(reader.remaining(), 0);
    };
    check({0, 0, 0}, 24);
    check({0, 1, 'x', 1}, 42);
    check({0, 1, 'x', 99}, 42);
}

TEST(OffsetCommit, PersistsTheNextOffsetForTheRequestedGroup) {
    TempDir dir;
    {
        protocol::BrokerMetadata broker{};
        broker.dataDir = dir.path;
        broker.addTopic("prices");
        broker.offsets.emplace(dir.path);
        const Bytes request{0,    8,    0,    5,    0,   0, 0, 42, 0xff, 0xff, 0, 1, 'g',
                            0xff, 0xff, 0xff, 0xff, 0,   0, 0, 0,  0,    1,    0, 6, 'p',
                            'r',  'i',  'c',  'e',  's', 0, 0, 0,  1,    0,    0, 0, 0,
                            0,    0,    0,    1,    0,   0, 0, 2,  0xff, 0xff};
        const Bytes expected{0,   0,   0,   42,  0,   0, 0, 0, 0, 0, 0, 1, 0, 6, 'p',
                             'r', 'i', 'c', 'e', 's', 0, 0, 0, 1, 0, 0, 0, 0, 0, 0};
        EXPECT_EQ(protocol::handleRequest(request, broker), expected);
        EXPECT_EQ(broker.offsets->fetch("g", "prices", 0), 4'294'967'298);
    }
    const storage::OffsetStore reopened(dir.path);
    EXPECT_EQ(reopened.fetch("g", "prices", 0), 4'294'967'298);
    EXPECT_FALSE(reopened.fetch("other", "prices", 0).has_value());
}

TEST(OffsetCommit, RejectsInvalidFramesBeforeSavingAnyPartition) {
    TempDir dir;
    protocol::BrokerMetadata broker{};
    broker.dataDir = dir.path;
    broker.addTopic("t");
    broker.offsets.emplace(dir.path);
    broker.offsets->commit("g", "t", 0, 7);
    Bytes request{0, 8, 0, 5,   0, 0, 0, 1, 0, 0, 0, 1, 'g', 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0,
                  1, 0, 1, 't', 0, 0, 0, 1, 0, 0, 0, 0, 0,   0,    0,    0,    0,    0, 0, 8, 0, 0};
    for (std::size_t length = 10; length < request.size(); ++length) {
        EXPECT_THROW(protocol::handleRequest(std::span{request}.first(length), broker),
                     std::out_of_range);
    }
    request.push_back(0);
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request.pop_back();
    request[3] = 4;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request[3] = 5;
    broker.maxFrameBytes = 24;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::length_error);
    EXPECT_EQ(broker.offsets->fetch("g", "t", 0), 7);
    broker.maxFrameBytes = 25;
    EXPECT_EQ(protocol::handleRequest(request, broker).size(), 25);
    EXPECT_EQ(broker.offsets->fetch("g", "t", 0), 8);
}

TEST(OffsetFetch, ReportsGroupErrorsWithoutReturningPositions) {
    protocol::BrokerMetadata broker{};
    const Bytes request{0, 9, 0, 4, 0, 0, 0, 42, 0, 0, 0, 1, 'g', 0xff, 0xff, 0xff, 0xff};
    const Bytes unavailable{0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0, 0, 0, 15};
    EXPECT_EQ(protocol::handleRequest(request, broker), unavailable);

    TempDir dir;
    broker.offsets.emplace(dir.path);
    const Bytes emptyGroup{0, 9, 0, 4, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0, 0};
    const Bytes invalid{0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0, 0, 0, 24};
    EXPECT_EQ(protocol::handleRequest(emptyGroup, broker), invalid);
}

TEST(OffsetFetch, EnforcesFrameLimitForSelectedAndAllOffsets) {
    TempDir dir;
    protocol::BrokerMetadata broker{};
    broker.dataDir = dir.path;
    broker.addTopic("t");
    broker.offsets.emplace(dir.path);
    broker.offsets->commit("g", "t", 0, 7);
    const Bytes selected{0, 9, 0, 4, 0, 0,   0, 42, 0, 0, 0, 1, 'g', 0,
                         0, 0, 1, 0, 1, 't', 0, 0,  0, 1, 0, 0, 0,   0};
    const Bytes all{0, 9, 0, 4, 0, 0, 0, 42, 0, 0, 0, 1, 'g', 0xff, 0xff, 0xff, 0xff};
    for (const auto &request : {selected, all}) {
        broker.maxFrameBytes = 37;
        EXPECT_EQ(protocol::handleRequest(request, broker).size(), 37);
        broker.maxFrameBytes = 36;
        EXPECT_THROW(protocol::handleRequest(request, broker), std::length_error);
    }
}

TEST(OffsetFetch, RejectsMalformedRequestsAndUnsupportedVersions) {
    protocol::BrokerMetadata broker{};
    const Bytes header{0, 9, 0, 4, 0, 0, 0, 42, 0, 0};
    const Bytes invalidBodies[]{{0xff, 0xff, 0, 0, 0, 0},
                                {0, 1, 'g', 0xff, 0xff, 0xff, 0xfe},
                                {0, 1, 'g', 0xff, 0xff, 0xff, 0xff, 0},
                                {0, 1, 'g', 0, 0, 0, 1, 0, 1, 't', 0xff, 0xff, 0xff, 0xff}};
    for (const auto &body : invalidBodies) {
        auto request = header;
        request.insert(request.end(), body.begin(), body.end());
        EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    }
    auto request = header;
    request.insert(request.end(), {0, 1, 'g', 0, 0, 0, 1, 0, 1, 't', 0, 0, 0, 1, 0, 0, 0, 0});
    for (std::size_t length = header.size(); length < request.size(); ++length) {
        EXPECT_THROW(protocol::handleRequest(std::span{request}.first(length), broker),
                     std::out_of_range);
    }
    request[3] = 0;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
}

TEST(InitProducerId, ValidatesTheEntireRequestAndResponseLimitBeforeAllocation) {
    TempDir dir;
    protocol::BrokerMetadata broker{};
    broker.producerIds.emplace(dir.path);
    Bytes request{0, 22, 0, 1, 0, 0, 0, 42, 0, 0, 0xff, 0xff, 0, 0, 0, 0};
    for (std::size_t length = 10; length < request.size(); ++length) {
        EXPECT_THROW(protocol::handleRequest(std::span{request}.first(length), broker),
                     std::out_of_range);
    }
    request.push_back(0);
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request.pop_back();
    request[3] = 0;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request[3] = 1;
    broker.maxFrameBytes = 19;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::length_error);
    broker.maxFrameBytes = 20;
    Bytes expected(20, 0);
    expected[3] = 42;
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
}

TEST(CreateTopics, ChecksFullRequestAndResponseLimitBeforeCreatingTopics) {
    TempDir dir;
    protocol::BrokerMetadata broker{};
    broker.dataDir = dir.path;
    Bytes request{0, 19, 0, 4, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0, 1, 'x', 0,
                  0, 0,  1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,   0};
    for (std::size_t length = 10; length < request.size(); ++length) {
        EXPECT_THROW(protocol::handleRequest(std::span{request}.first(length), broker),
                     std::out_of_range);
    }
    request.push_back(0);
    EXPECT_THROW(protocol::handleRequest(request, broker), std::invalid_argument);
    request.pop_back();
    broker.maxFrameBytes = 18;
    EXPECT_THROW(protocol::handleRequest(request, broker), std::length_error);
    EXPECT_TRUE(broker.topics.empty());
    EXPECT_TRUE(std::filesystem::is_empty(dir.path));
    broker.maxFrameBytes = 19;
    const Bytes expected{0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 'x', 0, 0, 0xff, 0xff};
    EXPECT_EQ(protocol::handleRequest(request, broker), expected);
    EXPECT_TRUE(broker.topics.contains("x"));
}
