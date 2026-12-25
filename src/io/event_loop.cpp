#include "event_loop.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <sys/socket.h>

namespace io {

static constexpr unsigned URING_ENTRIES = 4096;

bool EventLoop::init(const bool trace) {
    trace_ = trace;
    return io_uring_queue_init(URING_ENTRIES, &ring_, 0) >= 0;
}

void EventLoop::submit(const char* what) {
    const int submitted = io_uring_submit(&ring_);
    if (trace_) printf("[TRACE] %s submit=%d\n", what, submitted);
}

bool EventLoop::accept(const int fd, Completion& done) {
    io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
    if (!sqe) return false;
    io_uring_prep_accept(sqe, fd, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
    io_uring_sqe_set_data(sqe, &done);
    submit("accept");
    return true;
}

bool EventLoop::read(const int fd, void* buf, const unsigned len, Completion& done) {
    io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
    if (!sqe) return false;
    io_uring_prep_read(sqe, fd, buf, len, 0);
    io_uring_sqe_set_data(sqe, &done);
    submit("read");
    return true;
}

bool EventLoop::poll(const int fd, const unsigned events, Completion& done) {
    io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
    if (!sqe) return false;
    io_uring_prep_poll_add(sqe, fd, events);
    io_uring_sqe_set_data(sqe, &done);
    return true;
}

bool EventLoop::wait(const std::function<void()>& rearm) {
    io_uring_cqe* cqe = nullptr;
    int ret;
    if (first_wait_) {
        // prima asteptare: cu timeout - pe acest kernel am vazut CQE-ul
        // de listener pierdut la pornire (poll/accept armat corect,
        // conexiune in coada, si totusi nimic). La timeout re-submittm.
        __kernel_timespec first{3, 0};
        while (io_uring_submit(&ring_), (ret = io_uring_wait_cqe_timeout(&ring_, &cqe, &first)) == -ETIME) {
            if (trace_) printf("[TRACE] prima asteptare timeout - resubmit armarilor\n");
            rearm();
        }
        first_wait_ = false;
    } else {
        // cel mult o secunda de asteptare: bucla trebuie sa ajunga la sweep-ul ei
        __kernel_timespec tick{1, 0};
        ret = io_uring_submit_and_wait_timeout(&ring_, &cqe, 1, &tick, nullptr);
    }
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
        done->complete(cqe->res);
    }
    io_uring_cq_advance(&ring_, count);
    return true;
}

} // namespace io
