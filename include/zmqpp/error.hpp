#pragma once

#include <system_error>

namespace zmqpp {

/// Error category for libzmq errors.
///
/// Uses zmq_strerror for the human-readable messages.
const std::error_category& zmq_category() noexcept;

/// Throw std::system_error built from the current zmq_errno().
///
/// what is an optional context string included in the exception message.
void throw_last_error(const char* what = nullptr);

} // namespace zmqpp
