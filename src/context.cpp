#include "zmqpp/context.hpp"

#include <system_error>
#include <utility>
#include <zmq.h>
#include "zmqpp/error.hpp"

namespace zmqpp {

context::context(int io_threads) {
    m_handle = ::zmq_ctx_new();
    if (!m_handle) {
        throw_last_error("zmq_ctx_new");
    }
    if (::zmq_ctx_set(m_handle, ZMQ_IO_THREADS, io_threads) != 0) {
        const int err = ::zmq_errno();
        ::zmq_ctx_term(m_handle);
        m_handle = nullptr;
        throw std::system_error(err, zmq_category(), "zmq_ctx_set(ZMQ_IO_THREADS)");
    }
}

context::~context() {
    if (m_handle) {
        ::zmq_ctx_term(m_handle);
    }
}

context::context(context&& other) noexcept : m_handle(std::exchange(other.m_handle, nullptr)) {}

context& context::operator=(context&& other) noexcept {
    if (this != &other) {
        if (m_handle) {
            ::zmq_ctx_term(m_handle);
        }
        m_handle = std::exchange(other.m_handle, nullptr);
    }
    return *this;
}

void* context::native_handle() const noexcept {
    return m_handle;
}

void context::shutdown() {
    if (m_handle && ::zmq_ctx_shutdown(m_handle) != 0) {
        throw_last_error("zmq_ctx_shutdown");
    }
}

void context::terminate() {
    if (!m_handle) {
        return;
    }
    void* handle = std::exchange(m_handle, nullptr);
    if (::zmq_ctx_term(handle) != 0) {
        throw_last_error("zmq_ctx_term");
    }
}

} // namespace zmqpp
