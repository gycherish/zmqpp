#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"

namespace zmqpp {

/// @brief PUB side of a PUB/SUB topic-filtered broadcast.
///
/// Publishes outgoing messages to every connected SUB peer whose
/// subscription prefix matches the first frame. Subscribers that fall
/// behind (recv HWM exceeded) silently drop messages. Has no recv
/// capability.
class pub_socket : public detail::socket_base {
public:
    pub_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_PUB, exec} {}

    exec::task<void> async_send(std::span<const std::uint8_t> payload) {
        return send_one(payload, false);
    }

    exec::task<void> async_send_multipart(
        std::span<const std::span<const std::uint8_t>> frames) {
        return send_multipart(frames);
    }
};

} // namespace zmqpp
