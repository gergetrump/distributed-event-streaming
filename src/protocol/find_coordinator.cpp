#include "find_coordinator.hpp"
#include "request_limits.hpp"

#include <optional>
#include <stdexcept>

namespace protocol {

void handleFindCoordinator(BinaryReader &reader, BinaryWriter &writer,
                           const BrokerMetadata &broker) {
    constexpr std::int16_t invalidGroupId = 24;
    constexpr std::int16_t invalidRequest = 42;

    const auto key = reader.readNullableString();
    const auto type = reader.readByte();
    if (!key || reader.remaining() != 0) {
        throw std::invalid_argument("Invalid FindCoordinator request");
    }

    std::int16_t error = 0;
    if (type != 0) {
        error = invalidRequest;
    } else if (!validGroupId(*key)) {
        error = invalidGroupId;
    }

    writer.writeInt32(0); // throttle time
    writer.writeInt16(error);
    writer.writeNullableString(std::nullopt);
    if (error == 0) {
        writeBrokerEndpoint(writer, broker);
    } else {
        writer.writeInt32(-1);
        writer.writeNullableString("");
        writer.writeInt32(-1);
    }
}

} // namespace protocol
