#pragma once

#include "binary_writer.hpp"
#include "metadata.hpp"
#include "request_header.hpp"

#include <cstdint>
#include <span>
#include <vector>

namespace protocol {

void encodeResponseHeader(BinaryWriter &writer, const RequestHeader &request);

// The network layer handles the four-byte frame length in both directions.
std::vector<std::uint8_t> handleRequest(std::span<const std::uint8_t> payload,
                                        const BrokerMetadata &broker);

} // namespace protocol
