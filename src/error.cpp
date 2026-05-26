#include "zmqpp/error.hpp"

#include <string>
#include <system_error>
#include <zmq.h>

namespace zmqpp {

namespace {

class zmq_error_category_impl : public std::error_category {
public:
    const char* name() const noexcept override {
        return "zmqpp";
    }

    std::string message(int ev) const override {
        return ::zmq_strerror(ev);
    }
};

} // namespace

const std::error_category& zmq_category() noexcept {
    static zmq_error_category_impl instance;
    return instance;
}

void throw_last_error(const char* what) {
    const int err = ::zmq_errno();
    throw std::system_error(err, zmq_category(), what ? what : "zmqpp");
}

} // namespace zmqpp
