set_xmakever("3.0.0")
set_project("zmqpp")
set_version("0.1.0", {build = "%Y%m%d"})
set_languages("c++23")
set_encodings("utf-8")
set_warnings("all", "error")

option("with-iouring")
    set_default(true)
    set_showmenu(true)
    set_description("Enable io_uring support when doing async file io on linux, if false, use libaio")
option_end()

option("win32-winnt")
    set_default("0x0600")
    set_showmenu(true)
    set_description("Set the _WIN32_WINNT version macro on windows, e.g. 0x0600 (Vista), 0x0601 (Win7), 0x0A00 (Win10)")
option_end()

add_repositories("repo https://gitee.com/gycherish/xrepo.git")
add_requires("argparse", "catch2", "stdexec", "zeromq")

local asio_config = {
    ["with-iouring"] = get_config("with-iouring"),
    ["win32-winnt"] = get_config("win32-winnt")
}
add_requires("asio v1.38.2", {configs = asio_config})

add_rules("mode.debug", "mode.release")
add_includedirs("include")

-- Link the mingw C/C++ runtime statically, so the examples and tests run
-- outside an msys2 shell instead of failing to start on a missing
-- libstdc++/libgcc/libwinpthread.
if is_plat("mingw") then
    add_ldflags("-static", {force = true})
end

includes("src")
includes("tests")
includes("examples")

