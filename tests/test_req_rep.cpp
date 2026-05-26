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
#include "zmqpp/rep_socket.hpp"
#include "zmqpp/req_socket.hpp"

namespace {

using work_guard = asio::executor_work_guard<asio::any_io_executor>;

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{
        reinterpret_cast<const std::uint8_t*>(sv.data()),
        sv.size()};
}

auto round_trip(
    std::unique_ptr<zmqpp::req_socket> req,
    std::unique_ptr<zmqpp::rep_socket> rep,
    work_guard& work,
    std::string& reply_seen_by_req,
    std::string& request_seen_by_rep) -> exec::task<void> {
    auto client = [&]() -> exec::task<void> {
        zmqpp::message reply = co_await req->async_call(bytes_of("ping"));
        reply_seen_by_req = std::string{reply.as_string()};
    };
    auto server = [&]() -> exec::task<void> {
        zmqpp::message request = co_await rep->async_get();
        request_seen_by_rep = std::string{request.as_string()};
        co_await rep->async_reply(bytes_of("pong"));
    };

    co_await stdexec::when_all(client(), server());
    work.reset();
}

auto round_trip_multipart(
    std::unique_ptr<zmqpp::req_socket> req,
    std::unique_ptr<zmqpp::rep_socket> rep,
    work_guard& work,
    std::string& reply_joined,
    std::string& request_joined) -> exec::task<void> {
    auto client = [&]() -> exec::task<void> {
        const auto frames = std::array{
            bytes_of("op"),
            bytes_of("args"),
        };
        zmqpp::multipart reply = co_await req->async_call_multipart(frames);
        std::string joined;
        for (const auto& f : reply) {
            if (!joined.empty()) {
                joined += '|';
            }
            joined.append(f.as_string());
        }
        reply_joined = std::move(joined);
    };
    auto server = [&]() -> exec::task<void> {
        zmqpp::multipart request = co_await rep->async_get_multipart();
        std::string joined;
        for (const auto& f : request) {
            if (!joined.empty()) {
                joined += '|';
            }
            joined.append(f.as_string());
        }
        request_joined = std::move(joined);

        const auto reply_frames = std::array{
            bytes_of("status"),
            bytes_of("ok"),
        };
        co_await rep->async_reply_multipart(reply_frames);
    };

    co_await stdexec::when_all(client(), server());
    work.reset();
}

} // namespace

TEST_CASE("REQ/REP inproc single-frame round-trip", "[socket][req_rep]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string reply_seen;
    std::string request_seen;

    asio::post(io, [&] {
        auto rep = std::make_unique<zmqpp::rep_socket>(zctx, io.get_executor());
        auto req = std::make_unique<zmqpp::req_socket>(zctx, io.get_executor());
        rep->bind("inproc://req-rep-single");
        req->connect("inproc://req-rep-single");
        scope.spawn(round_trip(std::move(req), std::move(rep), work, reply_seen, request_seen));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(request_seen == "ping");
    REQUIRE(reply_seen == "pong");
}

TEST_CASE("REQ/REP inproc multipart round-trip", "[socket][req_rep]") {
    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    work_guard work{asio::make_work_guard(exec)};
    zmqpp::context zctx;
    exec::async_scope scope;
    std::string reply_joined;
    std::string request_joined;

    asio::post(io, [&] {
        auto rep = std::make_unique<zmqpp::rep_socket>(zctx, io.get_executor());
        auto req = std::make_unique<zmqpp::req_socket>(zctx, io.get_executor());
        rep->bind("inproc://req-rep-multi");
        req->connect("inproc://req-rep-multi");
        scope.spawn(round_trip_multipart(std::move(req), std::move(rep), work, reply_joined, request_joined));
    });

    io.run();
    stdexec::sync_wait(scope.on_empty());

    REQUIRE(request_joined == "op|args");
    REQUIRE(reply_joined == "status|ok");
}
