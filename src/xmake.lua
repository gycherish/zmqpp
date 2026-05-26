target("zmqpp")
    set_kind("static")
    add_files("*.cpp")
    add_packages("zeromq", "asio", "stdexec", {public = true})
