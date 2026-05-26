#include <array>
#include <chrono>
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
#include <asio/steady_timer.hpp>
#include <catch2/catch_test_macros.hpp>
#include <exec/async_scope.hpp>
#include <exec/asio/use_sender.hpp>
#include <exec/task.hpp>
#include <stdexec/execution.hpp>
#include "zmqpp/context.hpp"
#include "zmqpp/message.hpp"
#include "zmqpp/pub_socket.hpp"
#include "zmqpp/sub_socket.hpp"

namespace {

using work_guard = asio::executor_work_guard<asio::any_io_executor>;

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{
        reinterpret_cast<const std::uint8_t*>(sv.data()),
        sv.size()};
}

// Give SUB's ZMTP subscription frame time to reach PUB before publishing.
// Subscription propagation is asynchronous; with inproc it is fast but not
// instantaneous. 100ms is comfortably enough locally and in CI.
auto wait_subscription_propagation(asio::any_io_executor exec) -> exec::task<void> {
    asio::steady_timer timer{exec, std::chrono::milliseconds{100}};
    co_await timer.async_wait(exec::asio::use_sender);
}

auto round_trip(
    std::unique_ptr<zmqpp::pub_socket> pub,
    std::unique_ptr<zmqpp::sub_socket> sub,
    asio::any_io_executor exec,
    work_guard& work,
    std::string& received_out) -> exec::task<void> {
    sub->subscribe("");
    co_await wait_subscription_propagation(exec);

    co_await pub->async_send(bytes_of("hello pub/sub"));
    zmqpp::message msg = co_await sub->async_recv();
    received_out = std::string{msg.as_string()};
    work.reset();
}

auto round_trip_multipart(
    std::unique_ptr<zmqpp::pub_socket> pub,
    std::unique_ptr<zmqpp::sub_socket> sub,
    asio::any_io_executor exec,
    work_guard& work,
    std::string& joined_out) -> exec::task<void> {
    sub->subscribe("topic.");
    co_await wait_subscription_propagation(exec);

    const auto frames = std::array{
        bytes_of("topic.events"),
        bytes_of("payload-1"),
        bytes_of("payload-2"),
    };
    co_await pub->async_send_multipart(frames);

    zmqpp::multipart parts = co_await sub->async_recv_multipart();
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

TEST_CASE("PUB/SUB inproc round-trip with subscribe-all", "[socket][pub_sub]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string received;

    asio::post(io, [&] {
        auto pub = std::make_unique<zmqpp::pub_socket>(zctx, io.get_executor());
        auto sub = std::make_unique<zmqpp::sub_socket>(zctx, io.get_executor());
        pub->bind("inproc://pub-sub-single");
        sub->connect("inproc://pub-sub-single");
        scope.spawn(round_trip(std::move(pub), std::move(sub), exec, work, received));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(received == "hello pub/sub");
}

TEST_CASE("PUB/SUB inproc multipart with prefix subscription", "[socket][pub_sub]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string joined;

    asio::post(io, [&] {
        auto pub = std::make_unique<zmqpp::pub_socket>(zctx, io.get_executor());
        auto sub = std::make_unique<zmqpp::sub_socket>(zctx, io.get_executor());
        pub->bind("inproc://pub-sub-multi");
        sub->connect("inproc://pub-sub-multi");
        scope.spawn(round_trip_multipart(std::move(pub), std::move(sub), exec, work, joined));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(joined == "topic.events|payload-1|payload-2");
}
