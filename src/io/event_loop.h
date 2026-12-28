#pragma once

// SOLO-1: ring-ul io_uring si asteptarea lui. Nu stie de clienti sau de comenzi:
// fiecare operatie are un Completion, chemat cu rezultatul ei.

#include <algorithm>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <liburing.h>
#include <string_view>
#include <vector>
#include "task.h"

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
    auto fsync(const int fd, const unsigned flags = 0) {
        return Awaiter([this, fd, flags](Completion& done) {
            io_uring_sqe* s = sqe();
            io_uring_prep_fsync(s, fd, flags);
            io_uring_sqe_set_data(s, &done);
        });
    }
    auto fdatasync(const int fd) { return fsync(fd, IORING_FSYNC_DATASYNC); }
    // octetii scrisi, poate mai putini; `data` traieste si ea pana la rezultat
    auto write(const int fd, const std::string_view data, const uint64_t offset) {
        return Awaiter([this, fd, data, offset](Completion& done) {
            io_uring_sqe* s = sqe();
            io_uring_prep_write(s, fd, data.data(), static_cast<unsigned>(data.size()), offset);
            io_uring_sqe_set_data(s, &done);
        });
    }
    // octetii cititi, poate mai putini; 0 = capatul fisierului
    auto read(const int fd, char* data, const size_t len, const uint64_t offset) {
        return Awaiter([this, fd, data, len, offset](Completion& done) {
            io_uring_sqe* s = sqe();
            io_uring_prep_read(s, fd, data, static_cast<unsigned>(std::min<size_t>(len, 1u << 30)), offset);
            io_uring_sqe_set_data(s, &done);
        });
    }

    // O munca lunga lasa comenzile sa treaca: continua la urmatorul slices() si afla cat are voie
    // sa tina felia ei (cel putin un pas). Dupa o iteratie cu multe comenzi (pana la 8192 de
    // client), cat au durat ele, pana la 5 ms, sau un sfert daca au durat mult: altfel jurnalul ar
    // creste mai repede decat avanseaza munca. Corutinele care au cedat impart timpul acesta
    auto yield() {
        struct Yield {
            EventLoop& loop;
            bool await_ready() const noexcept { return false; }
            void await_suspend(const std::coroutine_handle<> waiter) { loop.yielded_.push_back(waiter); }
            std::chrono::nanoseconds await_resume() const noexcept { return loop.slice_; }
        };
        return Yield{*this};
    }
    // reia corutinele care au cedat; bucla il cheama dupa raspunsuri
    void slices();

    // Trimite ce e in coada, asteapta cel mult o secunda (deloc cu block = false sau cat o
    // corutina a cedat) si cheama ce s-a terminat.
    // false = asteptarea a esuat (deja logat)
    bool wait(bool block);

private:
    static void must(bool queued);
    io_uring_sqe* sqe();
    void poll(int fd, unsigned events, __kernel_timespec& timeout, Completion& done);
    void timer(__kernel_timespec& time, Completion& done);

    io_uring ring_{};
    std::vector<std::coroutine_handle<>> yielded_;
    std::chrono::steady_clock::time_point woke_{}; // sfarsitul ultimei asteptari: de aici ruleaza comenzile
    std::chrono::nanoseconds slice_{0};
    bool trace_ = false;
};

// Felia unei munci care inainteaza in pasi de ~256 KB:
//   if (pace.due(octeti)) pace.begin(co_await loop.yield());
class Pace {
public:
    static constexpr size_t kStep = 256 << 10;

    bool due(const size_t bytes) { // true = felia s-a terminat
        done_ += bytes;
        if (done_ < kStep) return false;
        done_ = 0;
        return std::chrono::steady_clock::now() - start_ >= slice_;
    }
    void begin(const std::chrono::nanoseconds slice) {
        slice_ = slice;
        start_ = std::chrono::steady_clock::now();
    }

private:
    size_t done_ = 0;
    std::chrono::nanoseconds slice_{0};
    std::chrono::steady_clock::time_point start_{};
};

// Citire completa: ce e in page cache, pe loc, restul prin ring. Poate sa nu cedeze deloc, deci
// o munca lunga isi numara octetii (Pace). false = eroare sau fisier prea scurt
Task<bool> read_all(EventLoop& loop, int fd, char* data, size_t len, uint64_t offset);

} // namespace io
