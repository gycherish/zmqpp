#pragma once

namespace zmqpp {

/// @brief RAII wrapper around zmq_ctx_t.
///
/// A context is the container for all sockets in a single process and is
/// thread-safe. Destruction calls zmq_ctx_term which blocks until all open
/// sockets in this context are closed.
class context {
public:
    /// @brief Create a new context.
    /// @param io_threads Number of background I/O threads. Defaults to 1.
    ///        Pass 0 only when the context is used solely for in-process
    ///        (inproc://) communication.
    /// @throws std::system_error on failure.
    explicit context(int io_threads = 1);

    /// @brief Terminate the context. Equivalent to calling terminate() then
    ///        swallowing any error.
    ~context();

    context(const context&) = delete;
    context& operator=(const context&) = delete;

    context(context&& other) noexcept;
    context& operator=(context&& other) noexcept;

    /// @brief Underlying zmq_ctx_t pointer. May be null after move-from or
    ///        after terminate().
    void* native_handle() const noexcept;

    /// @brief Initiate context shutdown. Pending blocking operations on
    ///        sockets in this context return with ETERM, but the context
    ///        itself is not yet destroyed.
    /// @throws std::system_error on failure.
    void shutdown();

    /// @brief Terminate the context, blocking until all sockets are closed.
    ///        After successful return native_handle() is null.
    /// @throws std::system_error on failure.
    void terminate();

private:
    void* m_handle{};
};

} // namespace zmqpp
