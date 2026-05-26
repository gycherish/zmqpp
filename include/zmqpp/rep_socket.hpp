#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp {

/// @brief REP side of a REQ/REP synchronous call.
///
/// Each transaction is async_get to receive an incoming request, then
/// async_reply (or async_reply_multipart) to send the response. libzmq
/// enforces recv-then-send ordering; calling out of order raises EFSM
/// as a system_error.
class rep_socket : public detail::socket_base {
public:
    rep_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_REP, exec} {}

    exec::task<message> async_get() {
        return recv_one();
    }

    exec::task<multipart> async_get_multipart() {
        return recv_multipart();
    }

    exec::task<void> async_reply(std::span<const std::uint8_t> payload) {
        return send_one(payload, false);
    }

    exec::task<void> async_reply_multipart(
        std::span<const std::span<const std::uint8_t>> frames) {
        return send_multipart(frames);
    }
};

} // namespace zmqpp
