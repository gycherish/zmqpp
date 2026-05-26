#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>
#include <zmq.h>

namespace zmqpp {

/// @brief RAII wrapper around a single zmq_msg_t frame received from libzmq.
///
/// The instance always owns an initialized zmq_msg_t and exposes a read-only
/// view of the payload that libzmq allocated for it. To populate it, pass
/// native_handle() to zmq_msg_recv (or equivalent). The payload itself is
/// never copied by this type.
///
/// Sending data does not need this type: a socket's async_send accepts
/// std::span / std::string_view directly and lets libzmq borrow the caller's
/// buffer for the lifetime of the send operation.
class message {
public:
    /// @brief Create an empty frame (size 0) ready to receive into.
    message() noexcept;

    ~message() noexcept;

    message(const message&) = delete;
    message& operator=(const message&) = delete;

    /// @brief Move-construct. @p other is left as a valid empty frame.
    message(message&& other) noexcept;

    /// @brief Move-assign. @p other is left as a valid empty frame.
    message& operator=(message&& other) noexcept;

    /// @brief Read-only view of the payload owned by libzmq.
    std::span<const std::uint8_t> data() const noexcept;

    /// @brief Payload reinterpreted as a string view (no validation).
    std::string_view as_string() const noexcept;

    /// @brief Payload size in bytes.
    std::size_t size() const noexcept;

    /// @brief Whether the payload is empty.
    bool empty() const noexcept;

    /// @brief Underlying zmq_msg_t pointer, e.g. for zmq_msg_recv.
    ::zmq_msg_t* native_handle() noexcept;
    const ::zmq_msg_t* native_handle() const noexcept;

private:
    ::zmq_msg_t m_msg;
};

/// @brief Ordered sequence of received frames forming a logical zmq message.
using multipart = std::vector<message>;

} // namespace zmqpp
