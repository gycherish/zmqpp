// PUB/SUB topic broadcast over TCP, driven by the terminal.
//
// Usage:
//   pub-sub-example pub tcp://127.0.0.1:5555
//   pub-sub-example sub tcp://127.0.0.1:5555 --topic prices.btc
// PUB exits on stdin EOF; SUB exits on Ctrl-C.

#include <csignal>
#include <cstdint>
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
#include "zmqpp/message.hpp"
#include "zmqpp/pub_socket.hpp"
#include "zmqpp/sub_socket.hpp"

namespace {

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{reinterpret_cast<const std::uint8_t*>(sv.data()), sv.size()};
}

exec::task<void> run_pub(asio::io_context& io, zmqpp::context& zctx, std::string endpoint) {
    try {
        zmqpp::pub_socket pub{zctx, io.get_executor()};
        pub.bind(endpoint);
        std::cout << "PUB bound to " << endpoint << " (Ctrl-D to quit)" << std::endl;

        line_reader input{io};
        while (true) {
            std::cout << "PUB -> " << std::flush;
            std::optional<std::string> line = co_await input.read_line();
            if (!line) {
                break;
            }
            if (line->empty()) {
                continue;
            }
            co_await pub.async_send(bytes_of(*line));
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

exec::task<void> run_sub(
    asio::any_io_executor exec, zmqpp::context& zctx,
    std::string endpoint, std::string topic) {
    try {
        zmqpp::sub_socket sub{zctx, exec};
        sub.connect(endpoint);
        sub.subscribe(topic);
        std::cout << "SUB connected to " << endpoint
                  << " topic=\"" << topic << "\" (Ctrl-C to quit)" << std::endl;
        while (true) {
            zmqpp::message msg = co_await sub.async_recv();
            std::cout << "SUB <- " << msg.as_string() << std::endl;
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

} // namespace

int main(int argc, char** argv) {
    argparse::ArgumentParser app{"pub-sub-example"};
    argparse::ArgumentParser pub_cmd{"pub"};
    pub_cmd.add_description("PUB server: bind endpoint, broadcast each stdin line.");
    pub_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to bind");
    argparse::ArgumentParser sub_cmd{"sub"};
    sub_cmd.add_description("SUB client: connect, subscribe to topic prefix, print frames.");
    sub_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to connect to");
    sub_cmd.add_argument("--topic")
        .default_value(std::string{""})
        .help("prefix filter (empty matches every message)");
    app.add_subparser(pub_cmd);
    app.add_subparser(sub_cmd);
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

    if (app.is_subcommand_used(pub_cmd)) {
        const auto endpoint = pub_cmd.get<std::string>("endpoint");
        asio::post(io, [&, endpoint] {
            scope.spawn(run_pub(io, zctx, endpoint)
                | stdexec::then([&]() noexcept { stop(); }));
        });
    }
    else if (app.is_subcommand_used(sub_cmd)) {
        const auto endpoint = sub_cmd.get<std::string>("endpoint");
        const auto topic = sub_cmd.get<std::string>("--topic");
        asio::post(io, [&, endpoint, topic] {
            scope.spawn(run_sub(exec, zctx, endpoint, topic)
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
