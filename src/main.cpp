#include "network/tcp_server.hpp"

#include <charconv>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>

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
        bool smoke_test = false;
        for (int i = 1; i < argc; ++i) {
            const std::string_view arg(argv[i]);
            if (arg == "--smoke-test") {
                smoke_test = true;
            } else if (arg == "--raw-echo") {
                config.raw_echo = true;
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

        // Echo the request body until the Kafka request handler is available.
        TcpServer server(config, [](TcpServer::Bytes request) { return request; });
        std::cout << "Broker listening on 127.0.0.1:" << server.port() << std::endl;
        if (!smoke_test) {
            server.run();
        }
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
