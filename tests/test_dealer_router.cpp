#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <asio/any_io_executor.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <catch2/catch_test_macros.hpp>
#include <exec/async_scope.hpp>
#include <exec/task.hpp>
#include <stdexec/execution.hpp>
#include "zmqpp/context.hpp"
#include "zmqpp/dealer_socket.hpp"
#include "zmqpp/message.hpp"
#include "zmqpp/router_socket.hpp"

namespace {

using work_guard = asio::executor_work_guard<asio::any_io_executor>;

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{
        reinterpret_cast<const std::uint8_t*>(sv.data()),
        sv.size()};
}

auto echo_round_trip(
    std::unique_ptr<zmqpp::dealer_socket> dealer,
    std::unique_ptr<zmqpp::router_socket> router,
    work_guard& work,
    std::string& reply_seen,
    std::string& payload_seen) -> exec::task<void> {
    auto client = [&]() -> exec::task<void> {
        co_await dealer->async_send(bytes_of("request"));
        zmqpp::message reply = co_await dealer->async_recv();
        reply_seen = std::string{reply.as_string()};
    };
    auto server = [&]() -> exec::task<void> {
        zmqpp::multipart incoming = co_await router->async_recv();
        // incoming[0] is the dealer's identity, incoming[1] is the payload.
        REQUIRE(incoming.size() == 2);
        payload_seen = std::string{incoming[1].as_string()};

        const auto reply_frames = std::array{
            incoming[0].data(),
            bytes_of("response"),
        };
        co_await router->async_send(reply_frames);
    };

    co_await stdexec::when_all(client(), server());
    work.reset();
}

auto two_clients_interleaved(
    std::unique_ptr<zmqpp::dealer_socket> dealer_a,
    std::unique_ptr<zmqpp::dealer_socket> dealer_b,
    std::unique_ptr<zmqpp::router_socket> router,
    work_guard& work,
    std::string& a_reply,
    std::string& b_reply) -> exec::task<void> {
    auto client_a = [&]() -> exec::task<void> {
        co_await dealer_a->async_send(bytes_of("from-a"));
        zmqpp::message reply = co_await dealer_a->async_recv();
        a_reply = std::string{reply.as_string()};
    };
    auto client_b = [&]() -> exec::task<void> {
        co_await dealer_b->async_send(bytes_of("from-b"));
        zmqpp::message reply = co_await dealer_b->async_recv();
        b_reply = std::string{reply.as_string()};
    };
    auto server = [&]() -> exec::task<void> {
        for (int i = 0; i < 2; ++i) {
            zmqpp::multipart incoming = co_await router->async_recv();
            REQUIRE(incoming.size() == 2);
            const std::string echo = "echo-" + std::string{incoming[1].as_string()};
            const auto reply_frames = std::array{
                incoming[0].data(),
                bytes_of(echo),
            };
            co_await router->async_send(reply_frames);
        }
    };

    co_await stdexec::when_all(client_a(), client_b(), server());
    work.reset();
}

} // namespace

TEST_CASE("DEALER/ROUTER inproc echo", "[socket][dealer_router]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string reply_seen;
    std::string payload_seen;

    asio::post(io, [&] {
        auto router = std::make_unique<zmqpp::router_socket>(zctx, io.get_executor());
        auto dealer = std::make_unique<zmqpp::dealer_socket>(zctx, io.get_executor());
        router->bind("inproc://dealer-router-echo");
        dealer->connect("inproc://dealer-router-echo");
        scope.spawn(echo_round_trip(
            std::move(dealer), std::move(router), work, reply_seen, payload_seen));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(payload_seen == "request");
    REQUIRE(reply_seen == "response");
}

TEST_CASE("ROUTER routes replies back to distinct DEALER peers", "[socket][dealer_router]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string a_reply;
    std::string b_reply;

    asio::post(io, [&] {
        auto router = std::make_unique<zmqpp::router_socket>(zctx, io.get_executor());
        auto dealer_a = std::make_unique<zmqpp::dealer_socket>(zctx, io.get_executor());
        auto dealer_b = std::make_unique<zmqpp::dealer_socket>(zctx, io.get_executor());
        router->bind("inproc://dealer-router-fanout");
        dealer_a->connect("inproc://dealer-router-fanout");
        dealer_b->connect("inproc://dealer-router-fanout");
        scope.spawn(two_clients_interleaved(
            std::move(dealer_a), std::move(dealer_b), std::move(router),
            work, a_reply, b_reply));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(a_reply == "echo-from-a");
    REQUIRE(b_reply == "echo-from-b");
}
