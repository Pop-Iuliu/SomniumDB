#pragma once

// SOLO-1: ring-ul io_uring si asteptarea lui. Nu stie de clienti sau de comenzi:
// fiecare operatie are un Completion, chemat cu rezultatul ei.

#include <functional>
#include <liburing.h>

namespace io {

// Trebuie sa traiasca pana la complete(); de acolo se poate elibera singur.
struct Completion {
    virtual void complete(int result) = 0; // rezultatul din CQE: >= 0, sau -errno

protected:
    ~Completion() = default; // nimeni nu sterge prin baza
};

class EventLoop {
public:
    // false = io_uring indisponibil
    bool init(bool trace);

    // false = ring plin, operatia nu a fost pusa si `done` nu va fi chemat.
    // accept si read pleaca pe loc; poll, la urmatorul wait()
    bool accept(int fd, Completion& done);
    bool read(int fd, void* buf, unsigned len, Completion& done);
    bool poll(int fd, unsigned events, Completion& done);

    // Trimite ce e in coada, asteapta cel mult o secunda si cheama ce s-a terminat.
    // `rearm` reia operatiile de la pornire daca prima asteptare nu primeste nimic.
    // false = asteptarea a esuat (deja logat)
    bool wait(const std::function<void()>& rearm);

private:
    void submit(const char* what);

    io_uring ring_{};
    bool trace_ = false;
    bool first_wait_ = true; // doar prima asteptare e sensibila la CQE-uri pierdute
};

} // namespace io
