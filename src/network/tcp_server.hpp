#pragma once

#include "deferred_reply.hpp"

#include <asio/awaitable.hpp>
#include <asio/channel.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/steady_timer.hpp>
#include <asio/thread_pool.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <set>
#include <vector>

struct ServerConfig {
    std::uint16_t port = 9092;
    std::size_t max_connections = 128;
    std::size_t max_frame_bytes = 1024 * 1024;
    std::size_t queue_depth = 32;
    std::chrono::milliseconds timeout{30000};
    bool raw_echo = false;
};

class TcpServer {
  public:
    using Bytes = std::vector<std::uint8_t>;
    using Handler = std::function<Bytes(Bytes, network::PendingReply &)>;

    TcpServer(ServerConfig config, Handler handler, std::function<void()> maintenance = {});
    std::uint16_t port() const;
    void run();

  private:
    using Socket = asio::ip::tcp::socket;

    asio::awaitable<void> acceptClients();
    asio::awaitable<void> serve(Socket &socket);
    asio::awaitable<Bytes> readRequest(Socket &socket);
    struct Wait {
        network::PendingReply pending;
        std::shared_ptr<asio::steady_timer> timer;
    };

    asio::awaitable<Bytes> process(Bytes request, Wait &wait);
    void scheduleMaintenance();
    void shutdown();

    ServerConfig config_;
    Handler handler_;
    std::function<void()> maintenance_;
    asio::io_context network_{1};
    asio::ip::tcp::acceptor acceptor_;
    std::list<Socket> clients_;
    std::set<asio::steady_timer *> waiting_;
    asio::channel<void()> worker_slots_;
    asio::steady_timer maintenance_timer_{network_};
    asio::steady_timer shutdown_deadline_{network_};
    asio::thread_pool worker_{1};
};
