#pragma once

#include <string_view>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp {

/// @brief SUB side of a PUB/SUB topic-filtered broadcast.
///
/// Receives messages from connected PUB peers whose first frame matches
/// a subscribed prefix. A freshly constructed SUB is subscribed to
/// nothing; call subscribe() at least once before any message is
/// delivered. Has no send capability.
class sub_socket : public detail::socket_base {
public:
    sub_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_SUB, exec} {}

    /// @brief Add a prefix filter. An empty prefix matches every message.
    void subscribe(std::string_view prefix) {
        raw_set_option(ZMQ_SUBSCRIBE, prefix.data(), prefix.size());
    }

    /// @brief Remove a previously added prefix filter.
    void unsubscribe(std::string_view prefix) {
        raw_set_option(ZMQ_UNSUBSCRIBE, prefix.data(), prefix.size());
    }

    exec::task<message> async_recv() {
        return recv_one();
    }

    exec::task<multipart> async_recv_multipart() {
        return recv_multipart();
    }
};

} // namespace zmqpp
