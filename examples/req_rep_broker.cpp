// REQ/REP through a DEALER/ROUTER broker, driven by the terminal.
//
// A broker bridges two ROUTER sockets: clients (REQ) connect the frontend,
// servers (REP) connect the backend. A REQ addresses a specific REP by
// putting the target's routing id as the first body frame; the broker reads
// it, routes to that REP, and routes the reply back to the originating REQ.
//
// Usage:
//   req-rep-broker-example broker [--frontend tcp://*:5570] [--backend tcp://*:5571]
//   req-rep-broker-example rep <id> [--broker tcp://127.0.0.1:5571]
//   req-rep-broker-example req     [--broker tcp://127.0.0.1:5570]
//
// At the REQ prompt type "<target-id> <message>" to send <message> to the
// REP whose id is <target-id>. REQ exits on stdin EOF; broker/REP on Ctrl-C.

#include <array>
#include <cstddef>
#include <cstdint>
#include <csignal>
#include <exception>
#include <iostream>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>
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
#include "zmqpp/req_socket.hpp"
#include "zmqpp/router_socket.hpp"

namespace {

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return std::span<const std::uint8_t>{reinterpret_cast<const std::uint8_t*>(sv.data()), sv.size()};
}

std::vector<std::span<const std::uint8_t>> frame_views(const zmqpp::multipart& m, std::size_t from) {
    std::vector<std::span<const std::uint8_t>> out;
    for (std::size_t i = from; i < m.size(); ++i) {
        out.push_back(m[i].data());
    }
    return out;
}

// frontend ROUTER (REQ side) and backend ROUTER (REP side) run as two
// coroutines over one io_context; they touch different sockets so the
// single-threaded reactor keeps them from overlapping on the same fd.
exec::task<void> run_broker(
    asio::any_io_executor exec, zmqpp::context& zctx,
    std::string frontend_ep, std::string backend_ep) {
    try {
        zmqpp::router_socket frontend{zctx, exec};
        zmqpp::router_socket backend{zctx, exec};
        frontend.bind(frontend_ep);
        backend.bind(backend_ep);
        std::cout << "broker frontend " << frontend_ep
                  << " backend " << backend_ep << " (Ctrl-C to quit)" << std::endl;

        auto req_to_rep = [&]() -> exec::task<void> {
            while (true) {
                // [req_id, empty, target_rep, request...]
                zmqpp::multipart m = co_await frontend.async_recv();
                // forward as [target_rep, req_id, empty, request...]
                std::vector<std::span<const std::uint8_t>> fwd;
                fwd.push_back(m[2].data());   // target → routing frame
                fwd.push_back(m[0].data());   // req_id → reply envelope
                fwd.push_back(m[1].data());   // empty delimiter
                for (std::size_t i = 3; i < m.size(); ++i) {
                    fwd.push_back(m[i].data());
                }
                co_await backend.async_send(fwd);
            }
        };
        auto rep_to_req = [&]() -> exec::task<void> {
            while (true) {
                // [rep_id, req_id, empty, reply...] → [req_id, empty, reply...]
                zmqpp::multipart m = co_await backend.async_recv();
                auto fwd = frame_views(m, 1);
                co_await frontend.async_send(fwd);
            }
        };
        co_await stdexec::when_all(req_to_rep(), rep_to_req());
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

// A DEALER acting as the reply side. set_routing_id gives the backend ROUTER
// a stable name to address it by — the ROUTER learns that mapping at connect
// (the ZMTP handshake carries the routing id), so no explicit READY is
// needed. A real REP socket can't be used here: until a REP has received a
// request it does not present itself to the ROUTER as routable, so the broker
// could never deliver the first request to it. DEALER is routable as soon as
// it connects. The request/reply envelope [req_id, empty, body] is handled
// by hand, which is exactly what REP would otherwise do for you.
exec::task<void> run_rep(
    asio::any_io_executor exec, zmqpp::context& zctx,
    std::string broker_ep, std::string id) {
    try {
        zmqpp::dealer_socket rep{zctx, exec};
        rep.set_routing_id(id);
        rep.connect(broker_ep);
        std::cout << "REP id=\"" << id << "\" connected to " << broker_ep
                  << " (Ctrl-C to quit)" << std::endl;
        while (true) {
            // [req_id, empty, request...]
            zmqpp::multipart m = co_await rep.async_recv_multipart();
            std::cout << "REP[" << id << "] <- " << m[2].as_string() << std::endl;
            const std::string reply = "echo from " + id + ": " + std::string{m[2].as_string()};
            const auto frames = std::array{m[0].data(), m[1].data(), bytes_of(reply)};
            co_await rep.async_send_multipart(frames);   // [req_id, empty, reply]
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

exec::task<void> run_req(
    asio::io_context& io, zmqpp::context& zctx, std::string broker_ep) {
    try {
        zmqpp::req_socket req{zctx, io.get_executor()};
        req.connect(broker_ep);
        std::cout << "REQ connected to " << broker_ep
                  << " - type \"<target-id> <message>\" (Ctrl-D to quit)" << std::endl;

        line_reader input{io};
        while (true) {
            std::cout << "REQ> " << std::flush;
            std::optional<std::string> line = co_await input.read_line();
            if (!line) {
                break;
            }
            const auto sep = line->find(' ');
            if (line->empty()) {
                continue;
            }
            if (sep == std::string::npos) {
                std::cout << "  (format: <target-id> <message>)" << std::endl;
                continue;
            }
            const std::string target = line->substr(0, sep);
            const std::string body = line->substr(sep + 1);

            const auto frames = std::array{bytes_of(target), bytes_of(body)};
            zmqpp::multipart reply = co_await req.async_call_multipart(frames);
            if (!reply.empty()) {
                std::cout << "REQ <- " << reply[0].as_string() << std::endl;
            }
        }
    }
    catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << std::endl;
    }
}

} // namespace

int main(int argc, char** argv) {
    argparse::ArgumentParser app{"req-rep-broker-example"};

    argparse::ArgumentParser broker_cmd{"broker"};
    broker_cmd.add_description("Bridge REQ clients (frontend) and REP servers (backend).");
    broker_cmd.add_argument("--frontend").default_value(std::string{"tcp://*:5570"});
    broker_cmd.add_argument("--backend").default_value(std::string{"tcp://*:5571"});

    argparse::ArgumentParser rep_cmd{"rep"};
    rep_cmd.add_description("REP server with a routing id the broker addresses it by.");
    rep_cmd.add_argument("id").help("routing id this REP registers under");
    rep_cmd.add_argument("--broker").default_value(std::string{"tcp://127.0.0.1:5571"});

    argparse::ArgumentParser req_cmd{"req"};
    req_cmd.add_description("REQ client: send '<target-id> <message>' lines from stdin.");
    req_cmd.add_argument("--broker").default_value(std::string{"tcp://127.0.0.1:5570"});

    app.add_subparser(broker_cmd);
    app.add_subparser(rep_cmd);
    app.add_subparser(req_cmd);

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

    if (app.is_subcommand_used(broker_cmd)) {
        const auto fe = broker_cmd.get<std::string>("--frontend");
        const auto be = broker_cmd.get<std::string>("--backend");
        asio::post(io, [&, fe, be] {
            scope.spawn(run_broker(exec, zctx, fe, be)
                | stdexec::then([&]() noexcept { stop(); }));
        });
    }
    else if (app.is_subcommand_used(rep_cmd)) {
        const auto ep = rep_cmd.get<std::string>("--broker");
        const auto id = rep_cmd.get<std::string>("id");
        asio::post(io, [&, ep, id] {
            scope.spawn(run_rep(exec, zctx, ep, id)
                | stdexec::then([&]() noexcept { stop(); }));
        });
    }
    else if (app.is_subcommand_used(req_cmd)) {
        const auto ep = req_cmd.get<std::string>("--broker");
        asio::post(io, [&, ep] {
            scope.spawn(run_req(io, zctx, ep)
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
