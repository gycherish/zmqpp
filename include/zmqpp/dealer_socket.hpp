#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp {

/// @brief DEALER socket — asynchronous REQ peer without lockstep.
///
/// Outbound messages are distributed round-robin to all connected peers
/// (typically ROUTER or REP). Inbound messages are fair-queued from all
/// peers. Unlike REQ, sends and recvs can be interleaved freely; the
/// caller is responsible for correlating replies with requests.
class dealer_socket : public detail::socket_base {
public:
    dealer_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_DEALER, exec} {}

    exec::task<void> async_send(std::span<const std::uint8_t> payload) {
        return send_one(payload, false);
    }

    exec::task<void> async_send_multipart(
        std::span<const std::span<const std::uint8_t>> frames) {
        return send_multipart(frames);
    }

    exec::task<message> async_recv() {
        return recv_one();
    }

    exec::task<multipart> async_recv_multipart() {
        return recv_multipart();
    }
};

} // namespace zmqpp
