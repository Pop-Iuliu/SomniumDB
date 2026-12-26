#pragma once

// SOLO-4: munca de fundal ca o corutina pe bucla: intre doua co_await nu ruleaza nimic altceva.

#include <coroutine>
#include <exception>
#include <optional>
#include <utility>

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

// O corutina pe care alta o asteapta: porneste la co_await si o reia cu rezultatul ei.
template <class T>
class Task {
public:
    struct promise_type {
        std::optional<T> result;
        std::coroutine_handle<> waiter;

        Task get_return_object() noexcept { return Task(std::coroutine_handle<promise_type>::from_promise(*this)); }
        std::suspend_always initial_suspend() noexcept { return {}; }
        auto final_suspend() noexcept {
            struct Resume {
                bool await_ready() const noexcept { return false; }
                std::coroutine_handle<> await_suspend(const std::coroutine_handle<promise_type> done) const noexcept {
                    return done.promise().waiter;
                }
                void await_resume() const noexcept {}
            };
            return Resume{};
        }
        void return_value(T value) { result = std::move(value); }
        void unhandled_exception() noexcept { std::terminate(); }
    };

    explicit Task(const std::coroutine_handle<promise_type> task) : task_(task) {}
    Task(const Task&) = delete;
    ~Task() { task_.destroy(); }

    bool await_ready() const noexcept { return false; }
    std::coroutine_handle<> await_suspend(const std::coroutine_handle<> waiter) {
        task_.promise().waiter = waiter;
        return task_;
    }
    T await_resume() { return std::move(*task_.promise().result); }

private:
    std::coroutine_handle<promise_type> task_;
};

} // namespace io
