#pragma once

#include "binary_writer.hpp"
#include "metadata.hpp"
#include "request_header.hpp"

#include <cstdint>
#include <span>
#include <vector>

namespace protocol {

void encodeResponseHeader(BinaryWriter &writer, const RequestHeader &request);

// The network layer handles framing. An empty result means no response (acks=0).
std::vector<std::uint8_t> handleRequest(std::span<const std::uint8_t> payload,
                                        BrokerMetadata &broker);

} // namespace protocol
