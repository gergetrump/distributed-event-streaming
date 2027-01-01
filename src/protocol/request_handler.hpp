#pragma once

#include "network/deferred_reply.hpp"

#include "binary_writer.hpp"
#include "metadata.hpp"
#include "request_header.hpp"

#include <cstdint>
#include <span>
#include <vector>

namespace protocol {

void encodeResponseHeader(BinaryWriter &writer, const RequestHeader &request);

// An empty result is either a deferred response or a one-way Produce request.
std::vector<std::uint8_t> handleRequest(std::span<const std::uint8_t> payload,
                                        BrokerMetadata &broker,
                                        network::PendingReply *pending = nullptr);

} // namespace protocol
