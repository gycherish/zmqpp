#include <cstddef>
#include <cstring>
#include <string_view>
#include <utility>
#include <catch2/catch_test_macros.hpp>
#include <zmq.h>
#include "zmqpp/message.hpp"

namespace {

void fill(zmqpp::message& msg, std::string_view text) {
    // Simulate what zmq_msg_recv would do: hand the frame's zmq_msg_t to
    // libzmq, which (re)initializes it with sized storage and writes the
    // payload. Here we drive zmq_msg_init_size + memcpy directly.
    ::zmq_msg_close(msg.native_handle());
    REQUIRE(::zmq_msg_init_size(msg.native_handle(), text.size()) == 0);
    if (!text.empty()) {
        std::memcpy(::zmq_msg_data(msg.native_handle()), text.data(), text.size());
    }
}

} // namespace

TEST_CASE("default message is empty", "[message]") {
    zmqpp::message msg;
    REQUIRE(msg.size() == 0);
    REQUIRE(msg.empty());
    REQUIRE(msg.data().size() == 0);
    REQUIRE(msg.native_handle() != nullptr);
}

TEST_CASE("message exposes the payload libzmq wrote into it", "[message]") {
    zmqpp::message msg;
    fill(msg, "hello world");
    REQUIRE(msg.size() == 11);
    REQUIRE_FALSE(msg.empty());
    REQUIRE(msg.as_string() == "hello world");
    REQUIRE(msg.data().size() == 11);
}

TEST_CASE("move-construct transfers payload and leaves source empty", "[message]") {
    zmqpp::message src;
    fill(src, "payload");
    zmqpp::message dst{std::move(src)};
    REQUIRE(dst.as_string() == "payload");
    REQUIRE(src.empty());
}

TEST_CASE("move-assign transfers payload and leaves source empty", "[message]") {
    zmqpp::message a;
    fill(a, "payload");
    zmqpp::message b;
    b = std::move(a);
    REQUIRE(b.as_string() == "payload");
    REQUIRE(a.empty());
}

TEST_CASE("self move-assign keeps payload intact", "[message]") {
    zmqpp::message msg;
    fill(msg, "payload");
    auto& ref = msg;
    msg = std::move(ref);
    REQUIRE(msg.as_string() == "payload");
}

TEST_CASE("multipart is a vector of message frames", "[message]") {
    zmqpp::multipart parts;
    parts.emplace_back();
    parts.emplace_back();
    fill(parts[0], "frame-1");
    fill(parts[1], "frame-2");
    REQUIRE(parts.size() == 2);
    REQUIRE(parts[0].as_string() == "frame-1");
    REQUIRE(parts[1].as_string() == "frame-2");
}
