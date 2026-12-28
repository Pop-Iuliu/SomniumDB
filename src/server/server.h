#pragma once

// SOLO-2: clientii serverului, de la accept la inchidere: registrul lor, armarile
// in ring si raspunsurile de la capatul iteratiei. Ce se intampla pe o conexiune
// (buffere, TLS, parsare, AUTH) e in net/connection.

#include <chrono>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>
#include "../config.h"
#include "../core/database.h"
#include "../io/event_loop.h"
#include "../net/connection.h"

// S3 "naigie": calutul de munca care nu se opreste pentru niciun client.
// Fiecare client are o coada de output ordonata; scrierile partiale se reiau
// pe evenimente io_uring POLLOUT, niciodata prin asteptare blocanta in timpul
// unei comenzi. Clientii care nu urmeaza citirea sunt deconectati la un cap.
class Server {
public:
    // listen_fd e deja deschis; net::init() a fost chemat
    Server(const Config& cfg, Database& db, io::EventLoop& loop, int listen_fd);

    void arm_listener();   // la pornire
    void submit_backlog(); // inainte de asteptare
    void resume();         // dupa asteptare: inca un buget pentru clientii care l-au depasit
    bool has_work() const { return !to_resume_.empty(); }
    void reply();          // la capatul iteratiei: AOF, apoi raspunsurile
    void sweep();          // cel mult o data pe secunda

private:
    using ClientPtr = std::shared_ptr<net::Client>;

    // zboara cu fiecare poll armat in ring; shared_ptr tine clientul viu pana la
    // CQE, chiar daca intre timp a fost deconectat
    struct PollTicket final : io::Completion {
        Server& server;
        ClientPtr client;
        bool for_write;

        PollTicket(Server& s, ClientPtr c, const bool w) : server(s), client(std::move(c)), for_write(w) {}
        void complete(int result) override;
    };

    struct Listener final : io::Completion {
        Server& server;
        explicit Listener(Server& s) : server(s) {}
        void complete(const int result) override { server.accepted(result); }
    };

    void arm_client(const ClientPtr& c, bool for_write);
    void accepted(int res);
    bool accept_lost() const;
    void ready(const ClientPtr& c, bool for_write);
    void serve(const ClientPtr& c);
    void queue_flush(const ClientPtr& c);
    void deliver_pubsub(int fd, const std::string& msg);
    void schedule_close(const ClientPtr& c);
    void close_unauthenticated(std::chrono::steady_clock::time_point now);

    const Config& cfg_;
    Database& db_;
    io::EventLoop& loop_;
    const int listen_fd_;
    Listener listener_{*this};

    std::unordered_map<int, ClientPtr> clients_;
    std::vector<PollTicket*> arm_backlog_;
    std::vector<ClientPtr> to_resume_; // au comenzi intregi ramase in in_buf
    std::vector<ClientPtr> to_flush_;  // raspunsuri de trimis la capatul iteratiei
    bool accept_seen_ = false;         // a venit macar un rezultat de accept
    bool accept_paused_ = false;       // acceptul se re-armeaza la urmatorul sweep, nu pe loc
    unsigned accept_failures_ = 0;     // logate agregat de sweep, cel mult o linie pe secunda
    int last_accept_error_ = 0;
    std::chrono::steady_clock::time_point next_sweep_ = std::chrono::steady_clock::now();
};
