// REQ/REP synchronous RPC over TCP, driven by the terminal.
//
// Usage:
//   req-rep-example rep tcp://127.0.0.1:5555
//   req-rep-example req tcp://127.0.0.1:5555
// REQ exits on stdin EOF; REP exits on Ctrl-C.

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
#include "zmqpp/rep_socket.hpp"
#include "zmqpp/req_socket.hpp"

namespace {

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{reinterpret_cast<const std::uint8_t*>(sv.data()), sv.size()};
}

exec::task<void> run_req(asio::io_context& io, zmqpp::context& zctx, std::string endpoint) {
    try {
        zmqpp::req_socket req{zctx, io.get_executor()};
        req.connect(endpoint);
        std::cout << "REQ connected to " << endpoint << " (Ctrl-D to quit)" << std::endl;

        line_reader input{io};
        while (true) {
            std::cout << "REQ -> " << std::flush;
            std::optional<std::string> line = co_await input.read_line();
            if (!line) {
                break;
            }
            if (line->empty()) {
                continue;
            }
            zmqpp::message reply = co_await req.async_call(bytes_of(*line));
            std::cout << "REQ <- " << reply.as_string() << std::endl;
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

exec::task<void> run_rep(asio::any_io_executor exec, zmqpp::context& zctx, std::string endpoint) {
    try {
        zmqpp::rep_socket rep{zctx, exec};
        rep.bind(endpoint);
        std::cout << "REP bound to " << endpoint << " (Ctrl-C to quit)" << std::endl;
        while (true) {
            zmqpp::message request = co_await rep.async_get();
            std::cout << "REP <- " << request.as_string() << std::endl;
            const std::string reply = "echo: " + std::string{request.as_string()};
            co_await rep.async_reply(bytes_of(reply));
            std::cout << "REP -> " << reply << std::endl;
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

} // namespace

int main(int argc, char** argv) {
    argparse::ArgumentParser app{"req-rep-example"};
    argparse::ArgumentParser req_cmd{"req"};
    req_cmd.add_description("REQ client: send each stdin line, print the reply.");
    req_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to connect to");
    argparse::ArgumentParser rep_cmd{"rep"};
    rep_cmd.add_description("REP server: bind endpoint, echo each request back.");
    rep_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to bind");
    app.add_subparser(req_cmd);
    app.add_subparser(rep_cmd);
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

    if (app.is_subcommand_used(req_cmd)) {
        const auto endpoint = req_cmd.get<std::string>("endpoint");
        asio::post(io, [&, endpoint] {
            scope.spawn(run_req(io, zctx, endpoint)
                | stdexec::then([&]() noexcept { stop(); }));
        });
    }
    else if (app.is_subcommand_used(rep_cmd)) {
        const auto endpoint = rep_cmd.get<std::string>("endpoint");
        asio::post(io, [&, endpoint] {
            scope.spawn(run_rep(exec, zctx, endpoint)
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
