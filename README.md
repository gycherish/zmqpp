# zmqpp

Asynchronous C++23 wrapper over [libzmq](https://github.com/zeromq/libzmq),
built on [asio](https://think-async.com/Asio/) and
[stdexec](https://github.com/nvidia/stdexec). Every operation is a
coroutine returning `exec::task<T>`; sockets are bound to an `asio`
executor so they integrate naturally with other asio-based IO.

## Features

- One C++ type per ZMTP pattern: `push_socket`, `pull_socket`,
  `pub_socket`, `sub_socket`, `req_socket`, `rep_socket`,
  `dealer_socket`, `router_socket`, `xpub_socket`, `xsub_socket`.
- Coroutine-first API: every `async_send` / `async_recv` (and their
  multipart variants) returns `exec::task<T>` and is awaited directly.
- Buffer types are non-owning views — `std::span<const std::uint8_t>`
  for single frames, `std::span<const std::span<const std::uint8_t>>`
  for multipart — so the caller controls allocation.
- `ZMQ_LINGER` defaulted to `0` so destruction never blocks.
- Cross-platform: Linux (epoll, optional io_uring) and Windows.

## Requirements

- C++23 compiler (GCC 14+, Clang 18+, MSVC 17.10+).
- [xmake](https://xmake.io/) ≥ 3.0.0.
- libzmq, asio, stdexec — pulled automatically via xmake / xrepo.

## Build

```sh
xmake f -m release                               # configure (use -m debug while developing)
xmake build                                      # build everything
xmake test                                       # run the catch2 test suite
xmake project -k compile_commands build          # export compile_commands.json
```

Linux defaults to io_uring; switch to epoll with:

```sh
xmake f -m release --with-iouring=n
```

Build with MinGW on Windows:

```sh
xmake f -m release -p mingw --sdk=/path/to/mingw
```

## Use as a package

Add the gitee xrepo and require zmqpp from your `xmake.lua`:

```lua
add_repositories("repo https://gitee.com/gycherish/xrepo.git")
add_requires("zmqpp")

target("your-app")
    set_kind("binary")
    add_files("main.cpp")
    add_packages("zmqpp")
```

The package forwards its `with-iouring` config to the asio dependency,
so picking io_uring or epoll affects both consistently. If your project
also depends on asio directly, pin it to the same value:

```lua
add_requires("zmqpp", {configs = {["with-iouring"] = true}})
add_requires("asio",  {configs = {["with-iouring"] = true}})
```

## Quick example

```cpp
#include <cstdint>
#include <span>
#include <string_view>
#include <asio/io_context.hpp>
#include <exec/async_scope.hpp>
#include <exec/task.hpp>
#include <stdexec/execution.hpp>
#include <zmqpp/context.hpp>
#include <zmqpp/dealer_socket.hpp>

std::span<const std::uint8_t> bytes_of(std::string_view sv) noexcept {
    return {reinterpret_cast<const std::uint8_t*>(sv.data()), sv.size()};
}

exec::task<void> client(asio::any_io_executor ex, zmqpp::context& ctx) {
    zmqpp::dealer_socket sock{ctx, ex};
    sock.connect("tcp://127.0.0.1:5555");
    co_await sock.async_send(bytes_of("hello"));
    zmqpp::message reply = co_await sock.async_recv();
    // use reply.as_string() / reply.data() / reply.size()
}

int main() {
    asio::io_context io;
    zmqpp::context ctx;
    exec::async_scope scope;
    scope.spawn(client(io.get_executor(), ctx));
    io.run();
    stdexec::sync_wait(scope.on_empty());
    ctx.shutdown();
}
```

## Examples

Terminal-driven demos under [examples/](examples/), one binary per pattern:

| Binary | What it shows |
|---|---|
| `push-pull-example` | PUSH/PULL fan-out |
| `pub-sub-example` | PUB/SUB topic broadcast |
| `req-rep-example` | REQ/REP synchronous RPC |
| `dealer-router-example` | DEALER/ROUTER asynchronous RPC |
| `xpub-xsub-example` | XPUB/XSUB with raw subscription control |
| `req-rep-broker-example` | REQ ↔ ROUTER broker ↔ DEALER worker with directed routing |

Each binary takes a subcommand to pick its role (`push` / `pull`,
`pub` / `sub`, ...). See the header comment in each file for the exact
invocation.

## License

[MIT](LICENSE)
