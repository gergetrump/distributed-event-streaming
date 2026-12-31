#include "init_producer_id.hpp"

#include <stdexcept>
#include <system_error>

namespace protocol {

void handleInitProducerId(BinaryReader &reader, BinaryWriter &writer, BrokerMetadata &broker) {
    const auto transaction = reader.readNullableString();
    reader.readInt32(); // Transaction timeout is unused for non-transactional producers.
    if (reader.remaining() != 0) {
        throw std::invalid_argument("Invalid InitProducerId request");
    }
    constexpr std::size_t responseBytes = 20;
    if (broker.maxFrameBytes < responseBytes) {
        throw std::length_error("InitProducerId response exceeds the frame limit");
    }

    constexpr std::int16_t invalidRequest = 42;
    constexpr std::int16_t storageError = 56;
    constexpr std::int16_t unknownServerError = -1;
    std::int64_t id = -1;
    std::int16_t error = 0;
    if (transaction) {
        error = invalidRequest;
    } else if (!broker.producerIds) {
        error = unknownServerError;
    } else {
        try {
            id = broker.producerIds->allocate();
        } catch (const std::system_error &) {
            error = storageError;
        } catch (const std::overflow_error &) {
            error = unknownServerError;
        }
    }

    writer.writeInt32(0); // throttle time
    writer.writeInt16(error);
    writer.writeInt64(id);
    writer.writeInt16(error ? -1 : 0); // producer epoch
}

} // namespace protocol
