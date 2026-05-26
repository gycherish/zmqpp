#include "zmqpp/message.hpp"

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <zmq.h>

namespace zmqpp {

message::message() noexcept {
    // zmq_msg_init is documented as always succeeding.
    ::zmq_msg_init(&m_msg);
}

message::~message() noexcept {
    ::zmq_msg_close(&m_msg);
}

message::message(message&& other) noexcept {
    ::zmq_msg_init(&m_msg);
    ::zmq_msg_move(&m_msg, &other.m_msg);
}

message& message::operator=(message&& other) noexcept {
    if (this != &other) {
        ::zmq_msg_move(&m_msg, &other.m_msg);
    }
    return *this;
}

std::span<const std::uint8_t> message::data() const noexcept {
    auto* mutable_self = const_cast<::zmq_msg_t*>(&m_msg);
    const auto* bytes = static_cast<const std::uint8_t*>(::zmq_msg_data(mutable_self));
    return {bytes, ::zmq_msg_size(mutable_self)};
}

std::string_view message::as_string() const noexcept {
    auto* mutable_self = const_cast<::zmq_msg_t*>(&m_msg);
    const auto* chars = static_cast<const char*>(::zmq_msg_data(mutable_self));
    return {chars, ::zmq_msg_size(mutable_self)};
}

std::size_t message::size() const noexcept {
    auto* mutable_self = const_cast<::zmq_msg_t*>(&m_msg);
    return ::zmq_msg_size(mutable_self);
}

bool message::empty() const noexcept {
    return size() == 0;
}

::zmq_msg_t* message::native_handle() noexcept {
    return &m_msg;
}

const ::zmq_msg_t* message::native_handle() const noexcept {
    return &m_msg;
}

} // namespace zmqpp
