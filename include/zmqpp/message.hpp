#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>
#include <zmq.h>

namespace zmqpp {

/// RAII wrapper around a single zmq_msg_t frame received from libzmq.
///
/// The instance always owns an initialized zmq_msg_t and exposes a read-only
/// view of the payload that libzmq allocated for it. To populate it, pass
/// native_handle() to zmq_msg_recv (or equivalent). The payload itself is
/// never copied by this type.
///
/// Sending data does not need this type: a socket's async_send accepts a
/// std::span directly and lets libzmq borrow the caller's buffer for the
/// lifetime of the send operation.
class message {
public:
    message() noexcept;
    ~message() noexcept;

    message(const message&) = delete;
    message& operator=(const message&) = delete;

    /// The moved-from source is left as a valid empty frame.
    message(message&& other) noexcept;
    message& operator=(message&& other) noexcept;

    /// Payload view; the bytes are owned by libzmq and live as long as this.
    std::span<const std::uint8_t> data() const noexcept;

    /// Payload reinterpreted as a string view, without validation.
    std::string_view as_string() const noexcept;

    std::size_t size() const noexcept;
    bool empty() const noexcept;

    ::zmq_msg_t* native_handle() noexcept;
    const ::zmq_msg_t* native_handle() const noexcept;

private:
    ::zmq_msg_t m_msg;
};

/// Ordered sequence of received frames forming one logical zmq message.
using multipart = std::vector<message>;

} // namespace zmqpp
