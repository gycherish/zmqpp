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
#include "zmqpp/xpub_socket.hpp"
#include "zmqpp/xsub_socket.hpp"

namespace {

using work_guard = asio::executor_work_guard<asio::any_io_executor>;

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{
        reinterpret_cast<const std::uint8_t*>(sv.data()),
        sv.size()};
}

auto wait_subscription_propagation(asio::any_io_executor exec) -> exec::task<void> {
    asio::steady_timer timer{exec, std::chrono::milliseconds{100}};
    co_await timer.async_wait(exec::asio::use_sender);
}

auto observe_subscription(
    std::unique_ptr<zmqpp::xpub_socket> xpub,
    std::unique_ptr<zmqpp::xsub_socket> xsub,
    work_guard& work,
    std::string& event_seen) -> exec::task<void> {
    auto observer = [&]() -> exec::task<void> {
        zmqpp::message event = co_await xpub->async_recv();
        event_seen = std::string{event.as_string()};
    };
    auto subscriber = [&]() -> exec::task<void> {
        co_await xsub->async_subscribe("topic.");
    };

    co_await stdexec::when_all(observer(), subscriber());
    work.reset();
}

auto end_to_end(
    std::unique_ptr<zmqpp::xpub_socket> xpub,
    std::unique_ptr<zmqpp::xsub_socket> xsub,
    asio::any_io_executor exec,
    work_guard& work,
    std::string& received) -> exec::task<void> {
    co_await xsub->async_subscribe("");
    co_await wait_subscription_propagation(exec);

    co_await xpub->async_send(bytes_of("xpub-xsub-hello"));
    zmqpp::message msg = co_await xsub->async_recv();
    received = std::string{msg.as_string()};
    work.reset();
}

} // namespace

TEST_CASE("XPUB observes XSUB subscription frame", "[socket][xpub_xsub]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string event_seen;

    asio::post(io, [&] {
        auto xpub = std::make_unique<zmqpp::xpub_socket>(zctx, io.get_executor());
        auto xsub = std::make_unique<zmqpp::xsub_socket>(zctx, io.get_executor());
        xpub->bind("inproc://xpub-xsub-event");
        xsub->connect("inproc://xpub-xsub-event");
        scope.spawn(observe_subscription(std::move(xpub), std::move(xsub), work, event_seen));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(event_seen.size() == 1 + 6);
    REQUIRE(static_cast<std::uint8_t>(event_seen[0]) == 0x01);
    REQUIRE(event_seen.substr(1) == "topic.");
}

TEST_CASE("XPUB/XSUB inproc round-trip", "[socket][xpub_xsub]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string received;

    asio::post(io, [&] {
        auto xpub = std::make_unique<zmqpp::xpub_socket>(zctx, io.get_executor());
        auto xsub = std::make_unique<zmqpp::xsub_socket>(zctx, io.get_executor());
        xpub->bind("inproc://xpub-xsub-msg");
        xsub->connect("inproc://xpub-xsub-msg");
        scope.spawn(end_to_end(std::move(xpub), std::move(xsub), exec, work, received));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(received == "xpub-xsub-hello");
}
