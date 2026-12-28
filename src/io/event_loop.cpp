#include "event_loop.h"

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <sys/socket.h>
#include <sys/uio.h>
#include <utility>

namespace io {

static constexpr unsigned URING_ENTRIES = 4096;

bool EventLoop::init(const bool trace) {
    trace_ = trace;
    return io_uring_queue_init(URING_ENTRIES, &ring_, 0) >= 0;
}

bool EventLoop::accept(const int fd, Completion& done) {
    io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
    if (!sqe) return false;
    io_uring_prep_accept(sqe, fd, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
    io_uring_sqe_set_data(sqe, &done);
    const int submitted = io_uring_submit(&ring_);
    if (trace_) printf("[TRACE] accept submit=%d\n", submitted);
    return true;
}

bool EventLoop::poll(const int fd, const unsigned events, Completion& done) {
    io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
    if (!sqe) return false;
    io_uring_prep_poll_add(sqe, fd, events);
    io_uring_sqe_set_data(sqe, &done);
    return true;
}

// Corutinele ruleaza dupa ce wait() a golit coada de trimitere si sunt cateva, deci loc e
// mereu. Fara el, corutina ar ramane suspendata pentru totdeauna.
void EventLoop::must(const bool queued) {
    if (queued) return;
    std::cerr << "io_uring: coada plina pentru o corutina\n";
    abort();
}

io_uring_sqe* EventLoop::sqe() {
    io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
    must(sqe != nullptr);
    return sqe;
}

void EventLoop::poll(const int fd, const unsigned events, __kernel_timespec& timeout, Completion& done) {
    io_uring_sqe* poll = sqe();
    io_uring_prep_poll_add(poll, fd, events);
    io_uring_sqe_set_data(poll, &done);
    poll->flags |= IOSQE_IO_LINK;
    io_uring_sqe* limit = sqe();
    io_uring_prep_link_timeout(limit, &timeout, 0);
    io_uring_sqe_set_data(limit, nullptr); // rezultatul conteaza doar prin poll
}

void EventLoop::timer(__kernel_timespec& time, Completion& done) {
    io_uring_sqe* timer = sqe();
    io_uring_prep_timeout(timer, &time, 0, 0);
    io_uring_sqe_set_data(timer, &done);
}

void EventLoop::slices() {
    if (yielded_.empty()) return;
    const std::chrono::nanoseconds busy = std::chrono::steady_clock::now() - woke_;
    slice_ = std::max(std::min<std::chrono::nanoseconds>(busy, std::chrono::milliseconds(5)), busy / 4) / yielded_.size();
    // una care cedeaza din nou asteapta iteratia urmatoare
    for (const auto waiter : std::exchange(yielded_, {})) waiter.resume();
}

bool EventLoop::wait(const bool block) {
    io_uring_cqe* cqe = nullptr;
    // cel mult o secunda de asteptare: bucla trebuie sa ajunga la sweep-ul ei
    __kernel_timespec tick{block && yielded_.empty() ? 1 : 0, 0};
    const int ret = io_uring_submit_and_wait_timeout(&ring_, &cqe, 1, &tick, nullptr);
    woke_ = std::chrono::steady_clock::now();
    if (ret < 0 && ret != -EINTR && ret != -ETIME) {
        std::cerr << "io_uring_submit_and_wait esuat: " << strerror(-ret) << "\n";
        return false;
    }
    if (trace_) printf("[TRACE] submit_and_wait ret=%d\n", ret);

    unsigned head;
    unsigned count = 0;
    io_uring_for_each_cqe(&ring_, head, cqe) {
        count++;
        auto* done = static_cast<Completion*>(io_uring_cqe_get_data(cqe));
        if (trace_) printf("[TRACE] CQE res=%d completion=%p\n", cqe->res, static_cast<void*>(done));
        if (done) done->complete(cqe->res);
    }
    io_uring_cq_advance(&ring_, count);
    return true;
}

Task<bool> read_all(EventLoop& loop, const int fd, char* data, size_t len, uint64_t offset) {
    while (len > 0) {
        const iovec part{data, len};
        ssize_t n = ::preadv2(fd, &part, 1, static_cast<off_t>(offset), RWF_NOWAIT);
        // nu e tot in cache, sau 0 fara sa fie capatul (un bug din Linux 5.9 si 5.10)
        if (n <= 0) n = co_await loop.read(fd, data, len, offset);
        if (n == -EINTR || n == -EAGAIN) continue;
        if (n <= 0) co_return false;
        data += n;
        len -= static_cast<size_t>(n);
        offset += static_cast<uint64_t>(n);
    }
    co_return true;
}

} // namespace io
