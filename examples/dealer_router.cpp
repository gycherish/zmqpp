// DEALER/ROUTER asynchronous RPC over TCP, driven by the terminal.
//
// Usage:
//   dealer-router-example router tcp://127.0.0.1:5555
//   dealer-router-example dealer tcp://127.0.0.1:5555
// DEALER exits on stdin EOF; ROUTER exits on Ctrl-C.

#include <algorithm>
#include <array>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstddef>
#include <exception>
#include <iostream>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <argparse/argparse.hpp>
#include <asio/any_io_executor.hpp>
#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/signal_set.hpp>
#include <exec/async_scope.hpp>
#include <exec/task.hpp>
#include <stdexec/execution.hpp>
#include "line_reader.hpp"
#include "zmqpp/context.hpp"
#include "zmqpp/dealer_socket.hpp"
#include "zmqpp/message.hpp"
#include "zmqpp/router_socket.hpp"

namespace {

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{reinterpret_cast<const std::uint8_t*>(sv.data()), sv.size()};
}

// Identity assigned by libzmq is opaque binary; show the first few bytes
// as hex so the routing is visible without ever assuming printable bytes.
std::string short_id(std::span<const std::uint8_t> id) {
    if (id.empty()) {
        return "<empty>";
    }
    std::string s = "0x";
    const std::size_t take = std::min<std::size_t>(4, id.size());
    for (std::size_t i = 0; i < take; ++i) {
        char buf[3];
        std::snprintf(buf, sizeof(buf), "%02x", id[i]);
        s += buf;
    }
    return s;
}

exec::task<void> run_dealer(asio::io_context& io, zmqpp::context& zctx, std::string endpoint) {
    try {
        zmqpp::dealer_socket dealer{zctx, io.get_executor()};
        dealer.connect(endpoint);
        std::cout << "DEALER connected to " << endpoint << " (Ctrl-D to quit)" << std::endl;

        line_reader input{io};
        while (true) {
            std::cout << "DEALER -> " << std::flush;
            std::optional<std::string> line = co_await input.read_line();
            if (!line) {
                break;
            }
            if (line->empty()) {
                continue;
            }
            co_await dealer.async_send(bytes_of(*line));
            zmqpp::message reply = co_await dealer.async_recv();
            std::cout << "DEALER <- " << reply.as_string() << std::endl;
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

exec::task<void> run_router(asio::any_io_executor exec, zmqpp::context& zctx, std::string endpoint) {
    try {
        zmqpp::router_socket router{zctx, exec};
        router.bind(endpoint);
        std::cout << "ROUTER bound to " << endpoint << " (Ctrl-C to quit)" << std::endl;
        while (true) {
            zmqpp::multipart incoming = co_await router.async_recv();
            const auto id = short_id(incoming[0].data());
            std::cout << "ROUTER <- " << id << " " << incoming[1].as_string() << std::endl;
            const std::string reply = "echo: " + std::string{incoming[1].as_string()};
            const std::array reply_frames{
                incoming[0].data(),
                bytes_of(reply),
            };
            co_await router.async_send(reply_frames);
            std::cout << "ROUTER -> " << id << " " << reply << std::endl;
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

} // namespace

int main(int argc, char** argv) {
    argparse::ArgumentParser app{"dealer-router-example"};
    argparse::ArgumentParser dealer_cmd{"dealer"};
    dealer_cmd.add_description("DEALER client: send each stdin line, print the reply.");
    dealer_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to connect to");
    argparse::ArgumentParser router_cmd{"router"};
    router_cmd.add_description("ROUTER server: bind endpoint, echo each request by identity.");
    router_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to bind");
    app.add_subparser(dealer_cmd);
    app.add_subparser(router_cmd);
    try {
        app.parse_args(argc, argv);
    }
    catch (const std::exception& e) {
        std::cerr << e.what() << "\n\n" << app << std::endl;
        return 1;
    }

    asio::io_context io;
    asio::any_io_executor exec{io.get_executor()};
    zmqpp::context zctx;
    exec::async_scope scope;
    asio::signal_set signals{io, SIGINT, SIGTERM};

    auto stop = [&]() {
        signals.cancel();
        scope.request_stop();
    };

    signals.async_wait([&](const std::error_code& ec, int signo) {
        if (ec == asio::error::operation_aborted) {
            return;
        }
        std::cout << "signal " << signo << " received, stop()" << std::endl;
        stop();
    });

    if (app.is_subcommand_used(dealer_cmd)) {
        const auto endpoint = dealer_cmd.get<std::string>("endpoint");
        asio::post(io, [&, endpoint] {
            scope.spawn(run_dealer(io, zctx, endpoint)
                | stdexec::then([&]() noexcept { stop(); }));
        });
    }
    else if (app.is_subcommand_used(router_cmd)) {
        const auto endpoint = router_cmd.get<std::string>("endpoint");
        asio::post(io, [&, endpoint] {
            scope.spawn(run_router(exec, zctx, endpoint)
                | stdexec::then([&]() noexcept { stop(); }));
        });
    }
    else {
        std::cerr << app;
        return 1;
    }

    io.run();
    stdexec::sync_wait(scope.on_empty());
    zctx.shutdown();
    return 0;
}
