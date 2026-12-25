#include "server.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include "../net/auth.h"

using namespace std;
using net::Client;

static constexpr auto AUTH_TIMEOUT = chrono::seconds(10); // SEC-18: cat poate tine un strain un loc

static void set_nonblocking(const int fd) {
    const int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

Server::Server(const Config& cfg, Database& db, io::EventLoop& loop, const int listen_fd, const int event_fd)
    : cfg_(cfg), db_(db), loop_(loop), listen_fd_(listen_fd), event_fd_(event_fd) {
    // mesajele Pub/Sub intra in cozile de output ale abonatilor
    db_.set_message_sink([this](const int fd, const string& msg) { deliver_pubsub(fd, msg); });
}

void Server::schedule_close(const ClientPtr& c) {
    if (c->closed) return;
    c->closed = true;
    net::track(*c);
    if (cfg_.trace_fd == -2 || cfg_.trace_fd == c->fd)
        printf("[TRACE] fd %d CLOSE\n", c->fd);
    db_.cleanup_client(c->fd);
    // un poll armat in ring tine socketul (si clientul, cu bufferele lui) in viata
    // dupa close; shutdown il trezeste acum si inchide conexiunea efectiv
    ::shutdown(c->fd, SHUT_RDWR);
    ::close(c->fd);
    clients_.erase(c->fd);
    // ticketele in zbor tin shared_ptr; CQE-urile viitoare vad closed si nu fac nimic
}

void Server::arm_client(const ClientPtr& c, const bool for_write) {
    if (c->closed) return;
    if (for_write && c->write_armed) return; // deja armat: doar bufferam
    if (!for_write && c->read_armed) return;
    // flagul se reporneste la CQE (sau la inchiderea clientului)
    if (for_write) c->write_armed = true;
    else c->read_armed = true;
    if (cfg_.trace_fd == -2 || cfg_.trace_fd == c->fd)
        printf("[TRACE] fd %d arm %s (backlog %zu)\n", c->fd, for_write ? "POLLOUT" : "POLLIN", arm_backlog_.size());
    arm_backlog_.push_back(new PollTicket(*this, c, for_write));
}

// inainte de submit: transformam armarile din backlog in SQE-uri.
// ticketele plecate in ring sunt eliberate la procesarea CQE-ului lor
void Server::submit_backlog() {
    size_t kept = 0;
    for (size_t i = 0; i < arm_backlog_.size(); ++i) {
        PollTicket* t = arm_backlog_[i];
        if (t->client->closed) {
            delete t; // inchis intre timp; fara CQE, eliberam aici
            continue;
        }
        if (!loop_.poll(t->client->fd, t->for_write ? POLLOUT : POLLIN, *t)) {
            arm_backlog_[kept++] = t; // ring plin: incercam la ciclul urmator
            continue;
        }
        // ownership mutat in ring: ticketul e eliberat la procesarea CQE-ului
    }
    arm_backlog_.resize(kept);
}

void Server::arm() {
    arm_listener();
    arm_eventfd();
}

// listenerul NU mai foloseste poll: accept direct in ring (op blocanta,
// CQE doar cand exista conexiune). Pollul pe socketul de listen s-a dovedit
// fragil la kernel 6.8 in setupul asta (CQE pierdut la pornire).
void Server::arm_listener() {
    if (loop_.accept(listen_fd_, listener_)) return;
    if (cfg_.trace_fd == -2) printf("[TRACE] arm_listener ESUAT (ring plin)\n");
    accept_paused_ = true; // reincercam la sweep, altfel serverul nu mai accepta niciodata
}

void Server::arm_eventfd() {
    // read blocant in ring: CQE doar cand contorul eventfd e nenul
    loop_.read(event_fd_, &eventfd_drain_buffer_, sizeof(eventfd_drain_buffer_), wakeup_);
}

// Raspunsurile nu pleaca pe loc: bucla le trimite la capatul iteratiei, dupa flush-ul
// AOF (ca beforeSleep din Redis). Niciun ack nu pleaca inaintea scrierii, iar un client
// care asteapta mai multe raspunsuri e trezit o singura data.
void Server::queue_flush(const ClientPtr& c) {
    if (c->flush_queued || c->write_armed) return; // write_armed: socket plin, POLLOUT il readuce aici
    c->flush_queued = true;
    to_flush_.push_back(c);
}

void Server::deliver_pubsub(const int fd, const string& msg) {
    const auto it = clients_.find(fd);
    if (it == clients_.end() || it->second->closed) return;
    if (it->second->resp3) {
        // RESP3: acelasi mesaj, trimis ca push ('>' in loc de '*'), ca sa nu se
        // confunde cu raspunsul unei comenzi trimise de abonat intre timp
        string push = msg;
        push[0] = '>';
        if (!net::enqueue_output(*it->second, push)) return schedule_close(it->second);
    } else if (!net::enqueue_output(*it->second, msg)) {
        return schedule_close(it->second);
    }

    queue_flush(it->second);
}

void Server::queue_work() {
    uint64_t one = 1;
    if (write(event_fd_, &one, sizeof(one)) < 0 && errno != EAGAIN) {
        cerr << "eventfd write esuat: " << strerror(errno) << "\n";
    }
}

// ruleaza inputul clientului si face ce a cerut conexiunea (REF-5: inchiderea si
// armarea raman aici); true = bugetul a lasat input complet neprocesat
bool Server::serve(const ClientPtr& c) {
    const net::Step step = net::process_buffered(*c, db_);
    if (step == net::Step::Drop) {
        schedule_close(c);
        return false;
    }
    if (c->pending_out() > 0) queue_flush(c);
    arm_client(c, false); // re-arm read
    return step == net::Step::More;
}

// SEC-18: o conexiune care nu se autentifica la timp elibereaza locul (fara
// parola toti clientii sunt autentificati, deci nu se inchide nimic)
void Server::close_unauthenticated(const chrono::steady_clock::time_point now) {
    vector<ClientPtr> late;
    for (const auto& [fd, c] : clients_) {
        if (!c->authenticated && now - c->connected > AUTH_TIMEOUT) late.push_back(c);
    }
    for (const auto& c : late) schedule_close(c); // schedule_close modifica clients_
}

// pompeaza inputul buffered ramas peste buget (declansat prin eventfd)
void Server::pump_work() {
    vector<ClientPtr> snapshot;
    snapshot.reserve(clients_.size());
    for (const auto& [fd, c] : clients_) snapshot.push_back(c);

    for (const auto& c : snapshot) {
        if (c->closed || c->in_buf.empty()) continue;
        if (serve(c)) queue_work(); // inca mai e lucru: re-signal
    }
}

void Server::accepted(const int res) {
    if (res >= 0 && clients_.size() >= cfg_.maxclients) {
        // SEC-6: fara Client, deci fara buffere; doar eroarea si inchiderea
        static constexpr char kFull[] = "-ERR max number of clients reached\r\n";
        ::send(res, kFull, sizeof(kFull) - 1, MSG_NOSIGNAL);
        ::close(res);
    } else if (res >= 0) {
        if (cfg_.trace_fd == -2) printf("[TRACE] accept fd %d\n", res);
        set_nonblocking(res); // SOCK_NONBLOCK deja; defensive
        auto c = make_shared<Client>(res);
        clients_[res] = c;
        arm_client(c, false);
    } else if (res != -EINTR) {
        // accept esuat: logat agregat de sweep si re-armat oricum, altfel
        // serverul nu mai accepta conexiuni niciodata. Fara fd-uri sau memorie,
        // un accept re-armat pe loc esueaza din nou pe loc: bucla tinea un
        // nucleu la 100% si scria milioane de linii de log pe secunda. Atunci
        // conexiunile asteapta in backlog, iar sweep-ul re-armeaza acceptul.
        ++accept_failures_;
        last_accept_error_ = -res;
        if (res == -EMFILE || res == -ENFILE || res == -ENOBUFS || res == -ENOMEM) {
            accept_paused_ = true;
            return;
        }
    }
    arm_listener(); // re-arm accept
}

void Server::PollTicket::complete(int) {
    // shared_ptr garanteaza ca obiectul traieste pana aici
    Server& s = server;
    const ClientPtr c = std::move(client);
    const bool writable = for_write;
    delete this;
    if (!c->closed) s.ready(c, writable);
}

void Server::ready(const ClientPtr& c, const bool for_write) {
    if (for_write) {
        c->write_armed = false;
        queue_flush(c);
        return;
    }
    c->read_armed = false;
    if (!net::drain_read(*c)) return schedule_close(c);
    if (serve(c)) {
        queue_work(); // mai sunt comenzi buff-uite fara event nou
    } else if (c->in_buf.size() >= c->input_cap()) {
        schedule_close(c); // o comanda incompleta a umplut bufferul
    }
}

// group commit: un singur write() in AOF pentru comenzile intregii iteratii, apoi
// raspunsurile; ce nu incape in socket pleaca pe POLLOUT
void Server::reply() {
    db_.flush_aof();
    for (const auto& c : to_flush_) {
        c->flush_queued = false;
        if (c->closed) continue;
        const auto r = net::flush_output(*c);
        if (r == net::FlushResult::Pending) arm_client(c, true);
        else if (r == net::FlushResult::Dead) schedule_close(c);
    }
    to_flush_.clear();
}

void Server::sweep() {
    const auto now = chrono::steady_clock::now();
    if (now < next_sweep_) return;
    close_unauthenticated(now);
    if (const unsigned failures = net::take_auth_failures()) { // SEC-20: cel mult o linie pe secunda
        printf("[AUTH] parole gresite: %u\n", failures);
    }
    if (accept_failures_) {
        printf("[ACCEPT] esecuri: %u (ultima: %s)\n", accept_failures_, strerror(last_accept_error_));
        accept_failures_ = 0;
    }
    if (accept_paused_) {
        accept_paused_ = false;
        arm_listener();
    }
    next_sweep_ = now + chrono::seconds(1);
}
