#include "zmqpp/xsub_socket.hpp"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string_view>
#include <vector>
#include <exec/task.hpp>

namespace zmqpp {

namespace {

// Opcodes libzmq's XSUB requires as the first byte of an outbound
// subscription message. See zmq_socket(3) under ZMQ_XSUB.
inline constexpr std::uint8_t xsub_subscribe_op = 0x01;
inline constexpr std::uint8_t xsub_unsubscribe_op = 0x00;

std::vector<std::uint8_t> make_subscription_frame(
    std::uint8_t opcode, std::string_view prefix) {
    std::vector<std::uint8_t> buffer(1 + prefix.size());
    buffer[0] = opcode;
    if (!prefix.empty()) {
        std::memcpy(buffer.data() + 1, prefix.data(), prefix.size());
    }
    return buffer;
}

} // namespace

exec::task<void> xsub_socket::async_subscribe(std::string_view prefix) {
    std::vector<std::uint8_t> frame = make_subscription_frame(xsub_subscribe_op, prefix);
    co_await send_one({frame.data(), frame.size()}, false);
}

exec::task<void> xsub_socket::async_unsubscribe(std::string_view prefix) {
    std::vector<std::uint8_t> frame = make_subscription_frame(xsub_unsubscribe_op, prefix);
    co_await send_one({frame.data(), frame.size()}, false);
}

} // namespace zmqpp
