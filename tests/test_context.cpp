#include <cerrno>
#include <string>
#include <system_error>
#include <utility>
#include <catch2/catch_test_macros.hpp>
#include "zmqpp/context.hpp"
#include "zmqpp/error.hpp"

TEST_CASE("context constructs with default io_threads", "[context]") {
    zmqpp::context ctx;
    REQUIRE(ctx.native_handle() != nullptr);
}

TEST_CASE("context accepts zero io_threads for inproc-only use", "[context]") {
    zmqpp::context ctx{0};
    REQUIRE(ctx.native_handle() != nullptr);
}

TEST_CASE("context rejects negative io_threads", "[context]") {
    REQUIRE_THROWS_AS(zmqpp::context{-1}, ::std::system_error);
}

TEST_CASE("context move-construct transfers handle", "[context]") {
    zmqpp::context src;
    void* handle = src.native_handle();
    REQUIRE(handle != nullptr);

    zmqpp::context dst{::std::move(src)};
    REQUIRE(dst.native_handle() == handle);
    REQUIRE(src.native_handle() == nullptr);
}

TEST_CASE("context move-assign releases previous handle", "[context]") {
    zmqpp::context a;
    zmqpp::context b;
    void* b_handle = b.native_handle();

    a = ::std::move(b);
    REQUIRE(a.native_handle() == b_handle);
    REQUIRE(b.native_handle() == nullptr);
}

TEST_CASE("context terminate clears the handle", "[context]") {
    zmqpp::context ctx;
    ctx.terminate();
    REQUIRE(ctx.native_handle() == nullptr);

    // Second terminate is a no-op.
    REQUIRE_NOTHROW(ctx.terminate());
}

TEST_CASE("zmq_category exposes the expected name", "[error]") {
    REQUIRE(::std::string{zmqpp::zmq_category().name()} == "zmqpp");
}

TEST_CASE("zmq_category produces non-empty messages", "[error]") {
    const auto msg = zmqpp::zmq_category().message(EINVAL);
    REQUIRE_FALSE(msg.empty());
}
