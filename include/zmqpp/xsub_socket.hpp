#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp {

/// @brief XSUB socket — SUB peer that drives subscriptions over the wire.
///
/// Unlike SUB, libzmq's XSUB does not accept ZMQ_SUBSCRIBE /
/// ZMQ_UNSUBSCRIBE setsockopt. Its public contract is that callers must
/// send a subscription message via zmq_msg_send: a single frame whose
/// first byte is the opcode (0x01 subscribe, 0x00 unsubscribe) followed
/// by the topic prefix. This is intentional — XSUB exists so proxies
/// and bridges can observe and reshape subscription traffic.
///
/// async_subscribe / async_unsubscribe build that frame for you.
/// async_send is the escape hatch for callers that want full control
/// over the wire bytes.
class xsub_socket : public detail::socket_base {
public:
    xsub_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_XSUB, exec} {}

    exec::task<void> async_subscribe(std::string_view prefix);
    exec::task<void> async_unsubscribe(std::string_view prefix);

    exec::task<void> async_send(std::span<const std::uint8_t> payload) {
        return send_one(payload, false);
    }

    exec::task<message> async_recv() {
        return recv_one();
    }

    exec::task<multipart> async_recv_multipart() {
        return recv_multipart();
    }
};

} // namespace zmqpp
