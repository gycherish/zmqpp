#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp {

/// @brief XPUB socket — PUB that also receives subscription events.
///
/// Sends behave exactly like PUB. async_recv exposes subscription
/// frames coming from peers: the first byte is 0x01 for subscribe and
/// 0x00 for unsubscribe, followed by the topic prefix. This is what
/// makes proxies, late-joiner caches, and selective forwarding possible.
class xpub_socket : public detail::socket_base {
public:
    xpub_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_XPUB, exec} {}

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
};

} // namespace zmqpp
