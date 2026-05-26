#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp {

/// @brief REQ side of a REQ/REP synchronous call.
///
/// Each async_call sends the request and waits for a single reply,
/// enforcing libzmq's strict send-then-recv state machine internally.
/// The caller never sees a half-completed transaction.
class req_socket : public detail::socket_base {
public:
    req_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_REQ, exec} {}

    exec::task<message> async_call(std::span<const std::uint8_t> payload);

    exec::task<multipart> async_call_multipart(
        std::span<const std::span<const std::uint8_t>> frames);
};

} // namespace zmqpp
