#include "network/tcp_server.hpp"
#include "protocol/request_handler.hpp"

#include <sys/resource.h>

#include <cerrno>
#include <charconv>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace {

std::uint64_t number(std::string_view text, std::uint64_t min, std::uint64_t max) {
    std::uint64_t value{};
    const auto end = text.data() + text.size();
    const auto [ptr, ec] = std::from_chars(text.data(), end, value);
    if (ec != std::errc{} || ptr != end || value < min || value > max) {
        throw std::invalid_argument("Invalid option value: " + std::string(text));
    }
    return value;
}

void limitTopics(protocol::BrokerMetadata &broker, std::size_t connections) {
    rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
        throw std::system_error(errno, std::generic_category(), "getrlimit");
    }
    // Leave room for Asio, internal logs, pending accepts and temporary storage files.
    constexpr std::uint64_t headroom = 20;
    auto reserved = headroom + connections;
    for ([[maybe_unused]] const auto &entry :
         std::filesystem::directory_iterator("/proc/self/fd")) {
        ++reserved;
    }
    // Each partition holds a directory lock and its active segment.
    if (limit.rlim_cur < reserved + 2) {
        throw std::runtime_error(
            "File descriptor limit too low. Raise ulimit -n or reduce --max-connections");
    }
    const auto capacity = (limit.rlim_cur - reserved) / 2;
    if (capacity < broker.maxTopics) {
        broker.maxTopics = capacity;
        std::cerr << "File descriptor limit reduces topic capacity to " << capacity << '\n';
    }
}

} // namespace

int main(int argc, char **argv) {
    try {
        std::signal(SIGXFSZ, SIG_IGN); // Report file size limits as write errors.
        ServerConfig config;
        protocol::BrokerMetadata broker{};
        std::vector<std::string_view> topics;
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
                topics.emplace_back(argv[++i]);
            } else if (arg == "--data-dir" && i + 1 < argc) {
                broker.dataDir = argv[++i];
                if (broker.dataDir.empty()) {
                    throw std::invalid_argument("Empty data directory");
                }
            } else if (arg == "--port" && i + 1 < argc) {
                config.port = number(argv[++i], 0, UINT16_MAX);
            } else if (arg == "--max-frame-bytes" && i + 1 < argc) {
                config.max_frame_bytes = number(argv[++i], 1, INT32_MAX);
            } else if (arg == "--segment-bytes" && i + 1 < argc) {
                broker.logConfig.segmentBytes = number(argv[++i], 1, INT32_MAX);
            } else if (arg == "--retention-bytes" && i + 1 < argc) {
                broker.logConfig.retentionBytes = number(argv[++i], 1, UINT64_MAX);
            } else if (arg == "--index-interval-bytes" && i + 1 < argc) {
                broker.logConfig.indexIntervalBytes = number(argv[++i], 1, INT32_MAX);
            } else if (arg == "--max-topics" && i + 1 < argc) {
                broker.maxTopics = number(argv[++i], 1, INT32_MAX);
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
        broker.maxFrameBytes = config.max_frame_bytes;
        if (!framed_echo && !config.raw_echo) {
            limitTopics(broker, config.max_connections);
            broker.producerIds.emplace(broker.dataDir);
            broker.logConfig.producerIdLimit = broker.producerIds->reservedLimit();
            broker.openTopics(topics);
            broker.offsets.emplace(broker.dataDir, broker.logConfig);
        }
        TcpServer::Handler handler = [&broker](const TcpServer::Bytes &request,
                                               network::PendingReply &pending) {
            return protocol::handleRequest(request, broker, &pending);
        };
        std::function<void()> maintenance;
        if (framed_echo || config.raw_echo) {
            handler = [](TcpServer::Bytes request, network::PendingReply &) { return request; };
        } else {
            maintenance = [&broker] { broker.expireGroups(); };
        }
        TcpServer server(config, std::move(handler), std::move(maintenance));
        broker.port = server.port();
        std::cout << "Broker listening on 127.0.0.1:" << broker.port << std::endl;
        if (!smoke_test) {
            server.run();
        }
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
