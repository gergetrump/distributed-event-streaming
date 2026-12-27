#include "network/tcp_server.hpp"
#include "protocol/request_handler.hpp"

#include <charconv>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace {

unsigned number(std::string_view text, unsigned min, unsigned max) {
    unsigned value{};
    const auto end = text.data() + text.size();
    const auto [ptr, ec] = std::from_chars(text.data(), end, value);
    if (ec != std::errc{} || ptr != end || value < min || value > max) {
        throw std::invalid_argument("Invalid option value: " + std::string(text));
    }
    return value;
}

} // namespace

int main(int argc, char **argv) {
    try {
        ServerConfig config;
        protocol::BrokerMetadata broker{};
        bool smoke_test = false;
        bool framed_echo = false;
        for (int i = 1; i < argc; ++i) {
            const std::string_view arg(argv[i]);
            if (arg == "--smoke-test") {
                smoke_test = true;
            } else if (arg == "--raw-echo") {
                config.raw_echo = true;
            } else if (arg == "--framed-echo") {
                framed_echo = true;
            } else if (arg == "--topic" && i + 1 < argc) {
                const std::string_view name(argv[++i]);
                if (!protocol::validTopicName(name)) {
                    throw std::invalid_argument("Invalid topic name: " + std::string(name));
                }
                broker.topics.emplace(name);
            } else if (arg == "--port" && i + 1 < argc) {
                config.port = number(argv[++i], 0, UINT16_MAX);
            } else if (arg == "--max-frame-bytes" && i + 1 < argc) {
                config.max_frame_bytes = number(argv[++i], 1, INT32_MAX);
            } else if (arg == "--max-connections" && i + 1 < argc) {
                config.max_connections = number(argv[++i], 1, INT32_MAX);
            } else if (arg == "--queue-depth" && i + 1 < argc) {
                config.queue_depth = number(argv[++i], 1, INT32_MAX);
            } else if (arg == "--timeout-ms" && i + 1 < argc) {
                config.timeout = std::chrono::milliseconds(number(argv[++i], 1, INT32_MAX));
            } else {
                throw std::invalid_argument("Unknown or incomplete option: " + std::string(arg));
            }
        }

        if (framed_echo && config.raw_echo) {
            throw std::invalid_argument("Choose only one echo mode");
        }
        TcpServer::Handler handler = [&broker](const TcpServer::Bytes &request) {
            return protocol::handleRequest(request, broker);
        };
        if (framed_echo || config.raw_echo) {
            handler = [](TcpServer::Bytes request) { return request; };
        }
        TcpServer server(config, std::move(handler));
        broker.port = server.port();
        broker.maxFrameBytes = config.max_frame_bytes;
        std::cout << "Broker listening on 127.0.0.1:" << broker.port << std::endl;
        if (!smoke_test) {
            server.run();
        }
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
