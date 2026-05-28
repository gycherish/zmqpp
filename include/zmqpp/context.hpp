#pragma once

namespace zmqpp {

/// RAII wrapper around zmq_ctx_t.
///
/// A context is the container for all sockets in a single process and is
/// thread-safe. Destruction calls zmq_ctx_term which blocks until all open
/// sockets in this context are closed.
class context {
public:
    /// io_threads is the number of background I/O threads (default 1). Pass 0
    /// only when the context is used solely for inproc:// communication.
    /// Throws std::system_error on failure.
    explicit context(int io_threads = 1);

    /// Calls terminate() and swallows any error.
    ~context();

    context(const context&) = delete;
    context& operator=(const context&) = delete;

    context(context&& other) noexcept;
    context& operator=(context&& other) noexcept;

    /// Null after move-from or after terminate().
    void* native_handle() const noexcept;

    /// Initiate shutdown: pending blocking ops on this context's sockets
    /// return ETERM, but the context itself is not yet destroyed. Throws
    /// std::system_error on failure.
    void shutdown();

    /// Terminate the context, blocking until all sockets are closed; after
    /// success native_handle() is null. Throws std::system_error on failure.
    void terminate();

private:
    void* m_handle{};
};

} // namespace zmqpp
