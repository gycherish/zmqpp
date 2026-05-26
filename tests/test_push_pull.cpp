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
#include "zmqpp/message.hpp"
#include "zmqpp/pull_socket.hpp"
#include "zmqpp/push_socket.hpp"

namespace {

using work_guard = asio::executor_work_guard<asio::any_io_executor>;

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{
        reinterpret_cast<const std::uint8_t*>(sv.data()),
        sv.size()};
}

auto round_trip(
    std::unique_ptr<zmqpp::push_socket> pusher,
    std::unique_ptr<zmqpp::pull_socket> puller,
    work_guard& work,
    std::string& received_out) -> exec::task<void> {
    co_await pusher->async_send(bytes_of("hello world"));
    zmqpp::message msg = co_await puller->async_recv();
    received_out = std::string{msg.as_string()};
    work.reset();
}

auto round_trip_multipart(
    std::unique_ptr<zmqpp::push_socket> pusher,
    std::unique_ptr<zmqpp::pull_socket> puller,
    work_guard& work,
    std::string& joined_out) -> exec::task<void> {
    const auto frames = std::array{
        bytes_of("alpha"),
        bytes_of("beta"),
        bytes_of("gamma"),
    };
    co_await pusher->async_send_multipart(frames);
    zmqpp::multipart parts = co_await puller->async_recv_multipart();
    std::string joined;
    for (const auto& f : parts) {
        if (!joined.empty()) {
            joined += '|';
        }
        joined.append(f.as_string());
    }
    joined_out = std::move(joined);
    work.reset();
}

} // namespace

TEST_CASE("PUSH/PULL inproc round-trip", "[socket][push_pull]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string received;

    asio::post(io, [&] {
        auto puller = std::make_unique<zmqpp::pull_socket>(zctx, io.get_executor());
        auto pusher = std::make_unique<zmqpp::push_socket>(zctx, io.get_executor());
        puller->bind("inproc://push-pull-single");
        pusher->connect("inproc://push-pull-single");
        scope.spawn(round_trip(std::move(pusher), std::move(puller), work, received));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(received == "hello world");
}

TEST_CASE("PUSH/PULL inproc multipart round-trip", "[socket][push_pull]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string joined;

    asio::post(io, [&] {
        auto puller = std::make_unique<zmqpp::pull_socket>(zctx, io.get_executor());
        auto pusher = std::make_unique<zmqpp::push_socket>(zctx, io.get_executor());
        puller->bind("inproc://push-pull-multi");
        pusher->connect("inproc://push-pull-multi");
        scope.spawn(round_trip_multipart(std::move(pusher), std::move(puller), work, joined));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(joined == "alpha|beta|gamma");
}
