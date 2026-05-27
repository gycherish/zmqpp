// PUSH/PULL fan-out over TCP, driven by the terminal.
//
// Usage:
//   push_pull_example pull tcp://127.0.0.1:5555   # bind, print incoming
//   push_pull_example push tcp://127.0.0.1:5555   # connect, send each
//                                                 # stdin line as a frame
// PUSH side exits on stdin EOF (Ctrl-D); PULL side exits on Ctrl-C.

#include <csignal>
#include <cstdint>
#include <iostream>
#include <istream>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <unistd.h>
#include <argparse/argparse.hpp>
#include <asio/any_io_executor.hpp>
#include <asio/error.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/posix/stream_descriptor.hpp>
#include <asio/read_until.hpp>
#include <asio/signal_set.hpp>
#include <asio/streambuf.hpp>
#include <exec/asio/use_sender.hpp>
#include <exec/async_scope.hpp>
#include <exec/task.hpp>
#include <stdexec/execution.hpp>
#include "zmqpp/context.hpp"
#include "zmqpp/message.hpp"
#include "zmqpp/pull_socket.hpp"
#include "zmqpp/push_socket.hpp"

namespace {

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{reinterpret_cast<const std::uint8_t*>(sv.data()), sv.size()};
}

exec::task<void> run_push(asio::any_io_executor exec, zmqpp::context& zctx, std::string endpoint) {
    zmqpp::push_socket pusher{zctx, exec};
    pusher.connect(endpoint);
    std::cout << "PUSH connected to " << endpoint << " (Ctrl-D to quit)" << std::endl;

    // dup so the descriptor's destructor closes our copy, not the real STDIN.
    asio::posix::stream_descriptor stdin_fd{exec, ::dup(STDIN_FILENO)};
    asio::streambuf buf;
    while (true) {
        std::cout << "PUSH -> " << std::flush;
        co_await asio::async_read_until(stdin_fd, buf, '\n', exec::asio::use_sender);
        std::istream is{&buf};
        std::string line;
        std::getline(is, line);
        if (line.empty()) {
            continue;
        }
        co_await pusher.async_send(bytes_of(line));
    }
}

exec::task<void> run_pull(asio::any_io_executor exec, zmqpp::context& zctx, std::string endpoint) {
    zmqpp::pull_socket puller{zctx, exec};
    puller.bind(endpoint);
    std::cout << "PULL bound to " << endpoint << " (Ctrl-C to quit)" << std::endl;
    while (true) {
        zmqpp::message msg = co_await puller.async_recv();
        std::cout << "PULL <- " << msg.as_string() << std::endl;
    }
}

} // namespace

int main(int argc, char** argv) {
    argparse::ArgumentParser app{"push-pull-example"};
    argparse::ArgumentParser push_cmd{"push"};
    push_cmd.add_description("PUSH client: send each stdin line as a frame.");
    push_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to connect to");
    argparse::ArgumentParser pull_cmd{"pull"};
    pull_cmd.add_description("PULL server: bind endpoint, print incoming frames.");
    pull_cmd.add_argument("endpoint")
        .default_value(std::string{"tcp://127.0.0.1:5555"})
        .help("zmq endpoint to bind");
    app.add_subparser(push_cmd);
    app.add_subparser(pull_cmd);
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
        zctx.shutdown();
        scope.request_stop();
    };

    signals.async_wait([&](const std::error_code& ec, int signo) {
        if (ec == asio::error::operation_aborted) {
            return;
        }
        std::cout << "signal " << signo << " received, stop()" << std::endl;
        stop();
    });

    if (app.is_subcommand_used(push_cmd)) {
        const auto endpoint = push_cmd.get<std::string>("endpoint");
        asio::post(io, [&, endpoint] {
            scope.spawn(run_push(exec, zctx, endpoint)
                | stdexec::upon_error([&](auto&&) noexcept {
                    stop();
                })
            );
        });
    }
    else if (app.is_subcommand_used(pull_cmd)) {
        const auto endpoint = pull_cmd.get<std::string>("endpoint");
        asio::post(io, [&, endpoint] {
            scope.spawn(run_pull(exec, zctx, endpoint)
                | stdexec::upon_error([&](auto&&) noexcept {
                    stop();
                })
            );
        });
    }
    else {
        std::cerr << app;
        return 1;
    }

    io.run();
    stdexec::sync_wait(scope.on_empty());
    return 0;
}
