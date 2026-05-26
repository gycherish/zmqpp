#pragma once

#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/detail/socket_base.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp {

/// @brief PULL side of a PUSH/PULL pipeline.
///
/// Receives messages distributed by upstream PUSH peers. Fair-queues
/// between multiple connected pushers. Has no send capability.
class pull_socket : public detail::socket_base {
public:
    pull_socket(context& ctx, executor_type exec)
        : socket_base{ctx, ZMQ_PULL, exec} {}

    exec::task<message> async_recv() {
        return recv_one();
    }

    exec::task<multipart> async_recv_multipart() {
        return recv_multipart();
    }
};

} // namespace zmqpp
