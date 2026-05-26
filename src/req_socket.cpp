#include "zmqpp/req_socket.hpp"

#include <cstdint>
#include <span>
#include <exec/task.hpp>
#include "zmqpp/message.hpp"

namespace zmqpp {

exec::task<message> req_socket::async_call(std::span<const std::uint8_t> payload) {
    co_await send_one(payload, false);
    co_return co_await recv_one();
}

exec::task<multipart> req_socket::async_call_multipart(
    std::span<const std::span<const std::uint8_t>> frames) {
    co_await send_multipart(frames);
    co_return co_await recv_multipart();
}

} // namespace zmqpp
