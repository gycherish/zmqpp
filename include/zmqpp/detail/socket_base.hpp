#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <asio/any_io_executor.hpp>
#include <asio/posix/stream_descriptor.hpp>
#include <exec/task.hpp>
#include "zmqpp/context.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp {
namespace detail {

/// @brief Common base for all zmq pattern sockets.
///
/// Owns the underlying zmq_socket_t and a non-owning view of its ZMQ_FD
/// wrapped in an asio descriptor for readiness polling. Derived classes
/// expose the pattern-specific async API and forward to the protected
/// primitives here.
///
/// Thread affinity: every operation on a socket_base instance — including
/// construction, bind/connect, async send/recv, and destruction — must run
/// on the executor passed at construction. libzmq sockets are not
/// thread-safe.
class socket_base {
public:
    using executor_type = asio::any_io_executor;

    ~socket_base();

    socket_base(const socket_base&) = delete;
    socket_base& operator=(const socket_base&) = delete;
    socket_base(socket_base&&) = delete;
    socket_base& operator=(socket_base&&) = delete;

    void bind(std::string_view endpoint);
    void unbind(std::string_view endpoint);
    void connect(std::string_view endpoint);
    void disconnect(std::string_view endpoint);

    void set_linger(std::chrono::milliseconds value);

    /// @brief Maximum number of outbound messages queued per peer.
    void set_send_hwm(int messages);

    /// @brief Maximum number of inbound messages queued per peer.
    void set_recv_hwm(int messages);

    /// @brief Stable routing id (ZMQ_ROUTING_ID, formerly ZMQ_IDENTITY) that a
    ///        ROUTER peer uses to address this socket. Must be called before
    ///        bind/connect. The id must be 1-255 bytes and must not begin with
    ///        a zero byte (reserved by libzmq). Meaningful for REQ/REP/DEALER/
    ///        ROUTER sockets.
    void set_routing_id(std::string_view id);

    void* native_handle() const noexcept;
    executor_type get_executor() const noexcept;

protected:
    socket_base(context& ctx, int zmq_socket_type, executor_type exec);

    /// @brief @p more sets ZMQ_SNDMORE so the frame is part of a multipart message.
    exec::task<void> send_one(std::span<const std::uint8_t> payload, bool more);

    exec::task<message> recv_one();

    exec::task<void> send_multipart(std::span<const std::span<const std::uint8_t>> frames);

    /// @brief Receive frames until ZMQ_RCVMORE is 0.
    exec::task<multipart> recv_multipart();

    void raw_set_option(int option, const void* data, std::size_t size);

private:
    int get_events() const;
    exec::task<void> wait_event(short desired_events);

    void* m_socket{};
    asio::posix::stream_descriptor m_fd;
    executor_type m_executor;
};

} // namespace detail
} // namespace zmqpp
