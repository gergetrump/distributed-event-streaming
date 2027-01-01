#include "tcp_server.hpp"
#include "frame.hpp"

#include <arpa/inet.h>
#include <asio/as_tuple.hpp>
#include <asio/cancel_after.hpp>
#include <asio/co_spawn.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/redirect_error.hpp>
#include <asio/signal_set.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include <algorithm>
#include <array>
#include <csignal>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <tuple>
#include <utility>

using asio::ip::tcp;

namespace {

void reportFailure(std::exception_ptr failure) {
    try {
        std::rethrow_exception(failure);
    } catch (const std::system_error &e) {
        if (e.code() != asio::error::eof && e.code() != asio::error::operation_aborted &&
            e.code() != asio::error::connection_reset && e.code() != asio::error::broken_pipe) {
            std::cerr << "Connection error: " << e.what() << '\n';
        }
    } catch (const std::exception &e) {
        std::cerr << "Request failed: " << e.what() << '\n';
    }
}

} // namespace

TcpServer::TcpServer(ServerConfig config, Handler handler, std::function<void()> maintenance)
    : config_(config), handler_(std::move(handler)), maintenance_(std::move(maintenance)),
      acceptor_(network_, {asio::ip::address_v4::loopback(), config.port}),
      worker_slots_(network_, config.queue_depth) {}

std::uint16_t TcpServer::port() const { return acceptor_.local_endpoint().port(); }

void TcpServer::run() {
    asio::signal_set signals(network_, SIGINT, SIGTERM);
    signals.async_wait([this](auto, int) { shutdown(); });
    asio::co_spawn(network_, acceptClients(), [](std::exception_ptr error) {
        if (error) {
            std::rethrow_exception(error);
        }
    });
    if (maintenance_) {
        scheduleMaintenance();
    }
    network_.run();
    worker_.join();
}

asio::awaitable<void> TcpServer::acceptClients() {
    while (acceptor_.is_open()) {
        asio::error_code error;
        auto socket =
            co_await acceptor_.async_accept(asio::redirect_error(asio::use_awaitable, error));
        if (!acceptor_.is_open()) {
            co_return;
        }
        if (error == asio::error::connection_aborted) {
            continue;
        }
        if (error == std::errc::too_many_files_open ||
            error == std::errc::too_many_files_open_in_system) {
            asio::steady_timer retry(network_, std::chrono::milliseconds(100));
            co_await retry.async_wait(asio::use_awaitable);
            continue;
        }
        if (error) {
            throw std::system_error(error, "accept");
        }
        if (clients_.size() >= config_.max_connections) {
            continue;
        }

        auto client = clients_.insert(clients_.end(), std::move(socket));
        asio::co_spawn(network_, serve(*client), [this, client](std::exception_ptr failure) {
            clients_.erase(client);
            if (!acceptor_.is_open() && clients_.empty()) {
                shutdown_deadline_.cancel();
            }
            if (failure) {
                reportFailure(failure);
            }
        });
    }
}

asio::awaitable<TcpServer::Bytes> TcpServer::readRequest(Socket &socket) {
    if (config_.raw_echo) {
        Bytes chunk(std::min<std::size_t>(4096, config_.max_frame_bytes));
        const auto count = co_await socket.async_read_some(asio::buffer(chunk),
                                                           asio::cancel_after(config_.timeout));
        chunk.resize(count);
        co_return chunk;
    }

    // Kafka prefixes each request with a signed, big-endian 32-bit byte count.
    std::uint32_t header;
    co_await asio::async_read(socket, asio::buffer(&header, sizeof(header)),
                              asio::cancel_after(config_.timeout));
    const auto size = ntohl(header);
    if (!network::validFrameSize(size, config_.max_frame_bytes)) {
        co_return Bytes{};
    }

    Bytes body(size);
    co_await asio::async_read(socket, asio::buffer(body), asio::cancel_after(config_.timeout));
    co_return body;
}

asio::awaitable<TcpServer::Bytes> TcpServer::process(Bytes request, Wait &wait) {
    if (wait.pending) {
        if (wait.pending->bytes.empty()) {
            wait.pending->expire();
        }
        co_return std::move(wait.pending->bytes);
    }

    auto reply = handler_(std::move(request), wait.pending);
    if (wait.pending) {
        wait.timer = std::make_shared<asio::steady_timer>(network_, wait.pending->deadline);
        wait.pending->wake = [this, timer = wait.timer] {
            asio::post(network_,
                       [timer] { timer->expires_at(asio::steady_timer::time_point::min()); });
        };
    }
    co_return reply;
}

asio::awaitable<void> TcpServer::serve(Socket &socket) {
    while (acceptor_.is_open()) {
        auto request = co_await readRequest(socket);
        if (request.empty()) {
            co_return;
        }

        Wait wait;
        Bytes reply;
        for (;;) {
            co_await worker_slots_.async_send();
            auto result = co_await asio::co_spawn(worker_, process(std::move(request), wait),
                                                  asio::as_tuple(asio::use_awaitable));
            worker_slots_.try_receive([](auto...) {});
            if (std::get<0>(result)) {
                std::rethrow_exception(std::get<0>(result));
            }
            reply = std::move(std::get<1>(result));
            if (!wait.timer) {
                break;
            }

            // Release the slot before waiting so another member can finish the join.
            if (acceptor_.is_open()) {
                waiting_.insert(wait.timer.get());
                asio::error_code error;
                co_await wait.timer->async_wait(asio::redirect_error(asio::use_awaitable, error));
                waiting_.erase(wait.timer.get());
            }
            wait.timer.reset();
        }
        if (reply.empty()) {
            continue;
        }

        if (reply.size() > config_.max_frame_bytes) {
            throw std::length_error("response exceeds the frame limit");
        }
        const auto header = htonl(static_cast<std::uint32_t>(reply.size()));
        const std::array buffers{asio::buffer(&header, config_.raw_echo ? 0 : sizeof(header)),
                                 asio::buffer(std::as_const(reply))};
        co_await asio::async_write(socket, buffers, asio::cancel_after(config_.timeout));
    }
}

void TcpServer::scheduleMaintenance() {
    if (!acceptor_.is_open()) {
        return;
    }
    maintenance_timer_.expires_after(std::chrono::milliseconds(100));
    maintenance_timer_.async_wait([this](asio::error_code error) {
        if (!error) {
            asio::post(worker_, [this] {
                maintenance_();
                // Only schedule the next check once this one has finished.
                asio::post(network_, [this] { scheduleMaintenance(); });
            });
        }
    });
}

void TcpServer::shutdown() {
    maintenance_timer_.cancel();
    acceptor_.close();
    for (auto *timer : waiting_) {
        timer->cancel();
    }
    if (clients_.empty()) {
        return;
    }

    // End pending reads and allow a short grace period for completed requests.
    for (auto &socket : clients_) {
        asio::error_code ignored;
        socket.shutdown(tcp::socket::shutdown_receive, ignored);
    }
    shutdown_deadline_.expires_after(std::chrono::seconds(1));
    shutdown_deadline_.async_wait([this](asio::error_code error) {
        if (!error) {
            for (auto &socket : clients_) {
                asio::error_code ignored;
                socket.close(ignored);
            }
        }
    });
}
