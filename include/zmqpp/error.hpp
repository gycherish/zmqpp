#pragma once

#include <system_error>

namespace zmqpp {

/// @brief Error category for libzmq errors. Uses zmq_strerror for messages.
const std::error_category& zmq_category() noexcept;

/// @brief Throw std::system_error built from current zmq_errno().
/// @param what Optional context string included in the exception message.
void throw_last_error(const char* what = nullptr);

} // namespace zmqpp
