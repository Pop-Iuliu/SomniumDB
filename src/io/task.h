#pragma once

// SOLO-4: munca de fundal ca o corutina pe bucla: intre doua co_await nu ruleaza nimic altceva.

#include <coroutine>
#include <exception>

namespace io {

// O corutina independenta: porneste pe loc si nu o asteapta nimeni. O exceptie care
// iese din ea opreste procesul, ca intr-un thread.
struct Job {
    struct promise_type {
        Job get_return_object() noexcept { return {}; }
        std::suspend_never initial_suspend() noexcept { return {}; }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::terminate(); }
    };
};

} // namespace io
