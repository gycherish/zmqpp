// XPUB/XSUB raw-control pub-sub over TCP, driven by the terminal.
//
// Usage:
//   xpub-xsub-example xpub tcp://127.0.0.1:5555
//   xpub-xsub-example xsub tcp://127.0.0.1:5555 --topic prices
//
// XPUB binds, waits to observe an XSUB subscription frame (printing the
// opcode + prefix), then accepts stdin lines and broadcasts them.
// XSUB connects, sends a subscription frame for the given prefix, and
// prints incoming messages. XPUB exits on stdin EOF, XSUB on Ctrl-C.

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
#include "zmqpp/xpub_socket.hpp"
#include "zmqpp/xsub_socket.hpp"

namespace {

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{reinterpret_cast<const std::uint8_t*>(sv.data()), sv.size()};
}

exec::task<void> run_xpub(asio::io_context& io, zmqpp::context& zctx, std::string endpoint) {
    try {
        zmqpp::xpub_socket xpub{zctx, io.get_executor()};
        xpub.bind(endpoint);
        std::cout << "XPUB bound to " << endpoint
                  << ", waiting for a subscriber..." << std::endl;

        // Block until at least one XSUB has subscribed. The first frame is
        // the wire-level subscription message: 0x01 followed by the prefix.
        zmqpp::message event = co_await xpub.async_recv();
        const auto bytes = event.data();
        if (!bytes.empty()) {
            const std::string_view op = bytes[0] == 0x01 ? "subscribe" : "unsubscribe";
            const std::string_view prefix{
                reinterpret_cast<const char*>(bytes.data() + 1),
                bytes.size() - 1};
            std::cout << "XPUB observed: " << op
                      << " prefix=\"" << prefix << "\"" << std::endl;
        }
        std::cout << "(Ctrl-D to quit)" << std::endl;

        line_reader input{io};
        while (true) {
            std::cout << "XPUB -> " << std::flush;
            std::optional<std::string> line = co_await input.read_line();
            if (!line) {
                break;
            }
            if (line->empty()) {
                continue;
            }
            co_await xpub.async_send(bytes_of(*line));
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

exec::task<void> run_xsub(
    asio::any_io_executor exec, zmqpp::context& zctx,
    std::string endpoint, std::string topic) {
    try {
        zmqpp::xsub_socket xsub{zctx, exec};
        xsub.connect(endpoint);
        co_await xsub.async_subscribe(topic);
        std::cout << "XSUB connected to " << endpoint
                  << " topic=\"" << topic << "\" (Ctrl-C to quit)" << std::endl;
        while (true) {
            zmqpp::message msg = co_await xsub.async_recv();
            std::cout << "XSUB <- " << msg.as_string() << std::endl;
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

} // namespace

int main(int argc, char** argv) {
    argparse::ArgumentParser app{"xpub-xsub-example"};
    argparse::ArgumentParser xpub_cmd{"xpub"};
    xpub_cmd.add_description("XPUB server: bind, observe subscriptions, then broadcast stdin lines.");
    xpub_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to bind");
    argparse::ArgumentParser xsub_cmd{"xsub"};
    xsub_cmd.add_description("XSUB client: connect, send a subscription frame, print incoming.");
    xsub_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to connect to");
    xsub_cmd.add_argument("--topic")
        .default_value(std::string{""})
        .help("prefix filter (empty subscribes to every message)");
    app.add_subparser(xpub_cmd);
    app.add_subparser(xsub_cmd);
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

    if (app.is_subcommand_used(xpub_cmd)) {
        const auto endpoint = xpub_cmd.get<std::string>("endpoint");
        asio::post(io, [&, endpoint] {
            scope.spawn(run_xpub(io, zctx, endpoint)
                | stdexec::then([&]() noexcept { stop(); }));
        });
    }
    else if (app.is_subcommand_used(xsub_cmd)) {
        const auto endpoint = xsub_cmd.get<std::string>("endpoint");
        const auto topic = xsub_cmd.get<std::string>("--topic");
        asio::post(io, [&, endpoint, topic] {
            scope.spawn(run_xsub(exec, zctx, endpoint, topic)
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
