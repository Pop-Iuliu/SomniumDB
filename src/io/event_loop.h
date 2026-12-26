#pragma once

// SOLO-1: ring-ul io_uring si asteptarea lui. Nu stie de clienti sau de comenzi:
// fiecare operatie are un Completion, chemat cu rezultatul ei.

#include <chrono>
#include <coroutine>
#include <functional>
#include <liburing.h>

namespace io {

// Trebuie sa traiasca pana la complete(); de acolo se poate elibera singur.
struct Completion {
    virtual void complete(int result) = 0; // rezultatul din CQE: >= 0, sau -errno

protected:
    ~Completion() = default; // nimeni nu sterge prin baza
};

// Ce asteapta co_await: `start` pune operatia in ring, iar co_await intoarce rezultatul
// ei. Sta in cadrul corutinei, deci traieste pana la complete().
template <class Start>
class Awaiter final : public Completion {
public:
    explicit Awaiter(Start start) : start_(start) {}
    bool await_ready() const noexcept { return false; }
    void await_suspend(const std::coroutine_handle<> waiter) {
        waiter_ = waiter;
        start_(*this);
    }
    int await_resume() const noexcept { return result_; }
    void complete(const int result) override {
        result_ = result;
        waiter_.resume();
    }

private:
    Start start_;
    std::coroutine_handle<> waiter_;
    int result_ = 0;
};

class EventLoop {
public:
    // false = io_uring indisponibil
    bool init(bool trace);

    // false = ring plin, operatia nu a fost pusa si `done` nu va fi chemat.
    // accept pleaca pe loc; poll, la urmatorul wait()
    bool accept(int fd, Completion& done);
    bool poll(int fd, unsigned events, Completion& done);

    // Pentru corutine: co_await loop.accept(fd)
    auto accept(const int fd) {
        return Awaiter([this, fd](Completion& done) { must(accept(fd, done)); });
    }
    // -ECANCELED = timpul a trecut
    auto poll(const int fd, const unsigned events, const std::chrono::seconds timeout) {
        return Awaiter([this, fd, events, ts = __kernel_timespec{timeout.count(), 0}](Completion& done) mutable {
            poll(fd, events, ts, done);
        });
    }
    auto sleep(const std::chrono::nanoseconds time) {
        return Awaiter([this, ts = __kernel_timespec{time.count() / 1'000'000'000, time.count() % 1'000'000'000}](
                           Completion& done) mutable { timer(ts, done); });
    }
    // fd trebuie sa ramana deschis pana la rezultat: kernelul il cauta abia cand ruleaza operatia
    auto fdatasync(const int fd) {
        return Awaiter([this, fd](Completion& done) {
            io_uring_sqe* s = sqe();
            io_uring_prep_fsync(s, fd, IORING_FSYNC_DATASYNC);
            io_uring_sqe_set_data(s, &done);
        });
    }

    // Trimite ce e in coada, asteapta cel mult o secunda (deloc cu block = false) si
    // cheama ce s-a terminat.
    // `rearm` reia operatiile de la pornire daca prima asteptare nu primeste nimic.
    // false = asteptarea a esuat (deja logat)
    bool wait(const std::function<void()>& rearm, bool block);

private:
    static void must(bool queued);
    io_uring_sqe* sqe();
    void poll(int fd, unsigned events, __kernel_timespec& timeout, Completion& done);
    void timer(__kernel_timespec& time, Completion& done);

    io_uring ring_{};
    bool trace_ = false;
    bool first_wait_ = true; // doar prima asteptare e sensibila la CQE-uri pierdute
};

} // namespace io
