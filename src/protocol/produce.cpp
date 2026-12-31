#include "produce.hpp"
#include "partition_request.hpp"
#include "record_batch.hpp"

#include <stdexcept>
#include <system_error>

namespace protocol {
namespace {

constexpr std::int16_t corruptMessage = 2;
constexpr std::int16_t unknownTopicOrPartition = 3;
constexpr std::int16_t messageTooLarge = 10;
constexpr std::int16_t invalidTopic = 17;
constexpr std::int16_t invalidAcks = 21;
constexpr std::int16_t invalidRequest = 42;
constexpr std::int16_t outOfOrderSequence = 45;
constexpr std::int16_t invalidProducerEpoch = 47;
constexpr std::int16_t storageError = 56;
constexpr std::int16_t unknownProducerId = 59;
constexpr std::int16_t unsupportedCompression = 76;

struct ProducePartition {
    std::int32_t index;
    std::span<const std::uint8_t> records;

    explicit ProducePartition(BinaryReader &reader) : index(reader.readInt32()) {
        const auto length = reader.readInt32();
        if (length < -1) {
            throw std::invalid_argument("Invalid records length");
        }
        if (length > 0) {
            records = reader.readBytes(length);
        }
    }
};

struct ProduceResult {
    std::int16_t error;
    std::int64_t offset = -1;
    std::int64_t startOffset = -1;
};

ProduceResult append(BrokerMetadata &broker, std::string_view name,
                     const ProducePartition &partition) {
    if (!validTopicName(name)) {
        return {invalidTopic};
    }
    const auto topic = broker.topics.find(name);
    if (topic == broker.topics.end() || partition.index != 0) {
        return {unknownTopicOrPartition};
    }
    if (partition.records.empty()) {
        return {invalidRequest};
    }
    // Leave room for a single-topic Fetch response containing the full batch.
    if (partition.records.size() + singlePartitionOverhead + name.size() > broker.maxFrameBytes) {
        return {messageTooLarge};
    }

    RecordBatch batch;
    try {
        batch = decodeRecordBatch(partition.records);
    } catch (const UnsupportedCompression &) {
        return {unsupportedCompression};
    } catch (const std::invalid_argument &) {
        return {corruptMessage};
    }
    ProducerBatch *last = nullptr;
    if (batch.producerId != -1) {
        if (!broker.producerIds || !broker.producerIds->issuedThisRun(batch.producerId)) {
            return {unknownProducerId};
        }
        if (batch.producerEpoch != 0) {
            return {invalidProducerEpoch};
        }
        last = &broker.lastBatches[{topic->first, partition.index, batch.producerId}];
        if (last->sequence == batch.baseSequence && last->count == batch.recordCount) {
            return {0, last->offset, topic->second.startOffset()};
        }
        // Kafka sequence numbers wrap from INT32_MAX to zero.
        const auto expected = (std::int64_t{last->sequence} + last->count) & INT32_MAX;
        if (batch.baseSequence != expected) {
            return {outOfOrderSequence};
        }
    }
    try {
        const auto offset = topic->second.append(partition.records, batch.recordCount);
        if (last) {
            *last = {batch.baseSequence, batch.recordCount, offset};
        }
        return {0, offset, topic->second.startOffset()};
    } catch (const std::system_error &) {
        return {storageError};
    }
}

} // namespace

bool handleProduce(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker) {
    const auto transaction = reader.readNullableString();
    const auto acks = reader.readInt16();
    const auto timeout = reader.readInt32();
    const auto topics = readTopics<ProducePartition>(reader);
    if (acks != 0 && responseSize(topics) > broker.maxFrameBytes) {
        throw std::length_error("Produce response exceeds the frame limit");
    }

    std::int16_t requestError = 0;
    if (acks < -1 || acks > 1) {
        requestError = invalidAcks;
    } else if (transaction || timeout < 0) {
        requestError = invalidRequest;
    }

    bool failed = false;
    writer.writeInt32(topics.size());
    for (const auto &topic : topics) {
        writer.writeNullableString(topic.name);
        writer.writeInt32(topic.partitions.size());
        for (const auto &partition : topic.partitions) {
            const auto result =
                requestError ? ProduceResult{requestError} : append(broker, topic.name, partition);
            failed |= result.error != 0;
            if (acks != 0) {
                writer.writeInt32(partition.index);
                writer.writeInt16(result.error);
                writer.writeInt64(result.offset);
                writer.writeInt64(-1); // producer timestamps
                writer.writeInt64(result.startOffset);
            }
        }
    }
    if (acks == 0 && failed) {
        throw std::invalid_argument("Produce failed with acks=0");
    }
    writer.writeInt32(0); // throttle time
    return acks != 0;
}

} // namespace protocol
