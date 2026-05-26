#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp {

/// @brief ROUTER socket — asynchronous REP peer with explicit identities.
///
/// Every received message arrives as a multipart whose first frame is
/// the sender peer's identity assigned by libzmq. Every sent message
/// must start with the target peer's identity; subsequent frames are
/// the payload. Unlike REP, sends and recvs can be interleaved freely
/// and the server can address any known peer, not just the last sender.
class router_socket : public detail::socket_base {
public:
    router_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_ROUTER, exec} {}

    /// @brief Receive a message. The first frame is the sender's identity.
    exec::task<multipart> async_recv() {
        return recv_multipart();
    }

    /// @brief Send a message. The first frame must be the target's identity.
    exec::task<void> async_send(std::span<const std::span<const std::uint8_t>> frames) {
        return send_multipart(frames);
    }
};

} // namespace zmqpp
