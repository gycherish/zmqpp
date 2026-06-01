target("zmqppconf")
    set_kind("phony")
    set_configdir("$(projectdir)/include/zmqpp")
    add_configfiles("config.hpp.in")

target("zmqpp")
    set_kind("static")
    add_files("*.cpp")
    add_packages("zeromq", "asio", "stdexec", {public = true})
    if is_plat("mingw") then
        add_ldflags("-static", {force = true})
    end
