#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"

namespace zmqpp {

/// @brief PUSH side of a PUSH/PULL pipeline.
///
/// Distributes outgoing messages round-robin to all connected PULL peers.
/// Has no recv capability.
class push_socket : public detail::socket_base {
public:
    push_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_PUSH, exec} {}

    exec::task<void> async_send(std::span<const std::uint8_t> payload) {
        return send_one(payload, false);
    }

    exec::task<void> async_send_multipart(
        std::span<const std::span<const std::uint8_t>> frames) {
        return send_multipart(frames);
    }
};

} // namespace zmqpp
