#include "zmqpp/detail/socket_base.hpp"

#if defined(_WIN32)
#include <winsock2.h>
#endif
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <asio/error_code.hpp>
#if defined(_WIN32)
#include <asio/ip/tcp.hpp>
#include <asio/socket_base.hpp>
#else
#include <asio/posix/descriptor_base.hpp>
#endif
#include <exec/asio/use_sender.hpp>
#include <exec/task.hpp>
#include <zmq.h>
#include "zmqpp/context.hpp"
#include "zmqpp/error.hpp"
#include "zmqpp/message.hpp"

namespace zmqpp::detail {

socket_base::socket_base(context& ctx, int zmq_socket_type, executor_type exec)
    : m_fd{exec}, m_executor{std::move(exec)} {
    m_socket = ::zmq_socket(ctx.native_handle(), zmq_socket_type);
    if (!m_socket) {
        throw_last_error("zmq_socket");
    }
    // Default ZMQ_LINGER to 0 so destruction never blocks on undelivered
    // messages. libzmq's default is -1 (wait forever for pending messages
    // to flush to a peer), which makes RAII teardown hang whenever the
    // peer is offline. Callers that need lingering can opt back in via
    // set_linger().
    const int linger = 0;
    if (::zmq_setsockopt(m_socket, ZMQ_LINGER, &linger, sizeof(linger)) != 0) {
        const int err = ::zmq_errno();
        ::zmq_close(m_socket);
        m_socket = nullptr;
        throw std::system_error(err, zmq_category(), "zmq_setsockopt(ZMQ_LINGER)");
    }
    // ZMQ_FD is an int on POSIX but a SOCKET (pointer-width) on Windows; the
    // buffer type must match or zmq_getsockopt rejects the size.
#if defined(_WIN32)
    ::SOCKET fd = INVALID_SOCKET;
#else
    int fd = -1;
#endif
    std::size_t fd_size = sizeof(fd);
    if (::zmq_getsockopt(m_socket, ZMQ_FD, &fd, &fd_size) != 0) {
        const int err = ::zmq_errno();
        ::zmq_close(m_socket);
        m_socket = nullptr;
        throw std::system_error(err, zmq_category(), "zmq_getsockopt(ZMQ_FD)");
    }
    asio::error_code ec;
#if defined(_WIN32)
    // libzmq's Windows signaler is an AF_INET TCP socket; assign with the
    // matching protocol so asio can poll it via async_wait.
    m_fd.assign(asio::ip::tcp::v4(), fd, ec);
#else
    m_fd.assign(fd, ec);
#endif
    if (ec) {
        ::zmq_close(m_socket);
        m_socket = nullptr;
        throw std::system_error(ec);
    }
}

socket_base::~socket_base() {
    // ZMQ_FD is owned by libzmq, not us; release before stream_descriptor
    // destruction so it does not close() the descriptor underneath libzmq.
    if (m_fd.is_open()) {
#if defined(_WIN32)
        asio::error_code ec;
        m_fd.release(ec);
#else
        m_fd.release();
#endif
    }
    if (m_socket) {
        ::zmq_close(m_socket);
    }
}

void socket_base::bind(std::string_view endpoint) {
    std::string ep{endpoint};
    if (::zmq_bind(m_socket, ep.c_str()) != 0) {
        throw_last_error("zmq_bind");
    }
}

void socket_base::unbind(std::string_view endpoint) {
    std::string ep{endpoint};
    if (::zmq_unbind(m_socket, ep.c_str()) != 0) {
        throw_last_error("zmq_unbind");
    }
}

void socket_base::connect(std::string_view endpoint) {
    std::string ep{endpoint};
    if (::zmq_connect(m_socket, ep.c_str()) != 0) {
        throw_last_error("zmq_connect");
    }
}

void socket_base::disconnect(std::string_view endpoint) {
    std::string ep{endpoint};
    if (::zmq_disconnect(m_socket, ep.c_str()) != 0) {
        throw_last_error("zmq_disconnect");
    }
}

void socket_base::set_linger(std::chrono::milliseconds value) {
    const int v = static_cast<int>(value.count());
    raw_set_option(ZMQ_LINGER, &v, sizeof(v));
}

void socket_base::set_send_hwm(int value) {
    raw_set_option(ZMQ_SNDHWM, &value, sizeof(value));
}

void socket_base::set_recv_hwm(int value) {
    raw_set_option(ZMQ_RCVHWM, &value, sizeof(value));
}

void socket_base::set_routing_id(std::string_view id) {
    raw_set_option(ZMQ_ROUTING_ID, id.data(), id.size());
}

void socket_base::raw_set_option(int option, const void* data, std::size_t size) {
    if (::zmq_setsockopt(m_socket, option, data, size) != 0) {
        throw_last_error("zmq_setsockopt");
    }
}

void* socket_base::native_handle() const noexcept {
    return m_socket;
}

socket_base::executor_type socket_base::get_executor() const noexcept {
    return m_executor;
}

int socket_base::get_events() const {
    int events = 0;
    std::size_t size = sizeof(events);
    if (::zmq_getsockopt(m_socket, ZMQ_EVENTS, &events, &size) != 0) {
        throw_last_error("zmq_getsockopt(ZMQ_EVENTS)");
    }
    return events;
}

exec::task<void> socket_base::wait_event(short desired_events) {
    while (true) {
        const int events = get_events();
        if (events & desired_events) {
            co_return;
        }
        try {
            co_await m_fd.async_wait(
#if defined(_WIN32)
                asio::socket_base::wait_read,
#else
                asio::posix::descriptor_base::wait_read,
#endif
                exec::asio::use_sender
            );
        }
        catch (const std::system_error&) {
            // ZMQ_FD is libzmq's internal edge-triggered notifier, not a
            // real I/O socket. Underlying transport changes (peer
            // disconnect, reconnect, EPOLLERR / EPOLLHUP) can surface as
            // EIO etc. here without the zmq socket itself being broken.
            // Drop the error, re-check ZMQ_EVENTS, and keep waiting. If
            // the socket is genuinely dead the next zmq_send /
            // zmq_msg_recv will raise it.
        }
    }
}

exec::task<void> socket_base::send_one(std::span<const std::uint8_t> payload, bool more) {
    const int flags = ZMQ_DONTWAIT | (more ? ZMQ_SNDMORE : 0);
    while (true) {
        const int rc = ::zmq_send(m_socket, payload.data(), payload.size(), flags);
        if (rc >= 0) {
            co_return;
        }
        const int err = ::zmq_errno();
        if (err == EINTR) {
            continue;
        }
        if (err != EAGAIN) {
            throw std::system_error(err, zmq_category(), "zmq_send");
        }
        co_await wait_event(ZMQ_POLLOUT);
    }
}

exec::task<message> socket_base::recv_one() {
    message msg;
    while (true) {
        const int rc = ::zmq_msg_recv(msg.native_handle(), m_socket, ZMQ_DONTWAIT);
        if (rc >= 0) {
            co_return msg;
        }
        const int err = ::zmq_errno();
        if (err == EINTR) {
            continue;
        }
        if (err != EAGAIN) {
            throw std::system_error(err, zmq_category(), "zmq_msg_recv");
        }
        co_await wait_event(ZMQ_POLLIN);
    }
}

exec::task<void> socket_base::send_multipart(
    std::span<const std::span<const std::uint8_t>> frames) {
    if (frames.empty()) {
        co_return;
    }
    for (std::size_t i = 0; i + 1 < frames.size(); ++i) {
        co_await send_one(frames[i], true);
    }
    co_await send_one(frames.back(), false);
}

exec::task<multipart> socket_base::recv_multipart() {
    multipart parts;
    while (true) {
        message frame = co_await recv_one();
        const bool has_more = ::zmq_msg_more(frame.native_handle()) != 0;
        parts.push_back(std::move(frame));
        if (!has_more) {
            break;
        }
    }
    co_return parts;
}

} // namespace zmqpp::detail
