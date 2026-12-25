#include <algorithm>
#include <iostream>
#include <string>
#include <optional>
#include <cstring>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <csignal>
#include <cerrno>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include "src/server/metrics.h"
#include "src/core/database.h"
#include "src/config.h"
#include "src/io/event_loop.h"
#include "src/net/connection.h"
#include "src/server/server.h"
#include "src/server/watchdog.h"
#include "src/storage/replicator.h"

using namespace std;

// SEC-16: SOMNIUM_TLS_CERT si SOMNIUM_TLS_KEY pornesc TLS pentru clienti si pentru replicare
static bool load_tls(const Config& cfg, SSL_CTX*& tls) {
    const auto& cert = cfg.tls_cert;
    const auto& key = cfg.tls_key;
    if (!cert && !key) return true;
    tls = SSL_CTX_new(TLS_method());
    // un handshake repetat pe aceeasi conexiune costa CPU fara sa treaca prin capuri (OpenSSL 1.1.1 il permite implicit)
    if (tls) SSL_CTX_set_options(tls, SSL_OP_NO_RENEGOTIATION);
    if (cert && key && tls && SSL_CTX_set_min_proto_version(tls, TLS1_2_VERSION) == 1 &&
        SSL_CTX_use_certificate_chain_file(tls, cert->c_str()) == 1 &&
        SSL_CTX_use_PrivateKey_file(tls, key->c_str(), SSL_FILETYPE_PEM) == 1 && SSL_CTX_check_private_key(tls) == 1) {
        return true;
    }
    cerr << "TLS: SOMNIUM_TLS_CERT si SOMNIUM_TLS_KEY trebuie sa fie impreuna un certificat PEM si cheia lui\n";
    ERR_print_errors_fp(stderr);
    return false;
}

// fiecare client tine un fd, iar serverul are si el cateva (ring, AOF, cold storage,
// snapshot-uri, metrici, replicare). Ca Redis: ridicam limita moale cat permite cea tare,
// iar daca tot nu ajunge, micsoram SOMNIUM_MAXCLIENTS. Altfel accept() da EMFILE inainte
// de cap, iar clientul in plus nu mai primeste "max number of clients reached".
static bool fit_fd_limit(Config& cfg) {
    const rlim_t reserved = 32 + 2 * static_cast<rlim_t>(cfg.peers.size());
    const rlim_t want = std::min<uint64_t>(cfg.maxclients, 1u << 30) + reserved;
    rlimit lim{};
    if (getrlimit(RLIMIT_NOFILE, &lim) != 0) return true;
    if (lim.rlim_cur < want) {
        rlimit raised = lim;
        raised.rlim_cur = lim.rlim_max == RLIM_INFINITY ? want : std::min(want, lim.rlim_max);
        if (setrlimit(RLIMIT_NOFILE, &raised) == 0) lim = raised;
    }
    if (lim.rlim_cur >= want) return true;
    if (lim.rlim_cur <= reserved) {
        cerr << "Limita de fd-uri (ulimit -n " << lim.rlim_cur << ") nu ajunge serverului: e nevoie de peste "
             << reserved << "\n";
        return false;
    }
    cerr << "SOMNIUM_MAXCLIENTS=" << cfg.maxclients << " nu incape in limita de fd-uri (ulimit -n "
         << lim.rlim_cur << "): folosesc " << lim.rlim_cur - reserved << "\n";
    cfg.maxclients = lim.rlim_cur - reserved;
    return true;
}

int main() {
    // SEC-3: tot ce cream e doar al proprietarului (si 0600 explicit la fiecare open)
    umask(077);

    std::optional<Config> loaded = load_config();
    if (!loaded) return 1;
    Config& cfg = *loaded;
    if (!fit_fd_limit(cfg)) return 1;
    static SSL_CTX* tls = nullptr; // nullptr = text clar
    if (!load_tls(cfg, tls)) return 1;
    net::init(cfg, tls);

    if (cfg.metrics) start_prometheus_exporter(9090, cfg.metrics_bind);
    signal(SIGPIPE, SIG_IGN);
    // o limita de marime a fisierelor (ulimit -f, LimitFSIZE=) ar omori procesul la fiecare
    // pornire cand AOF-ul o atinge; ignorat, write() da EFBIG, tratat ca orice scriere esuata
    signal(SIGXFSZ, SIG_IGN);

    // loguri utile in fisiere si la moarte prin semnal
    setvbuf(stdout, nullptr, _IOLBF, 0);

    const int event_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (event_fd < 0) {
        cerr << "Nu pot crea eventfd: " << strerror(errno) << "\n";
        return 1;
    }

    const int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    // listenerul RAMANE blocant: acceptul in ring e gestionat async de io-wq,
    // iar fd nonblocking ar produce re-inarmari in ciclu fara conexiuni
    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in address{};
    address.sin_family = AF_INET;
    inet_pton(AF_INET, cfg.bind.c_str(), &address.sin_addr); // validata de load_config
    address.sin_port = htons(static_cast<uint16_t>(cfg.port));

    if (bind(listen_fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) < 0) {
        cerr << "Nu pot face bind pe " << cfg.bind << ":" << cfg.port << ": " << strerror(errno) << "\n";
        close(listen_fd);
        return 1;
    }

    io::EventLoop loop;
    if (!loop.init(cfg.trace_fd == -2)) {
        cerr << "Eroare la initializarea io_uring. Kernel prea vechi? :( \n";
        return 1;
    }

    // REF-1: datele se deschid abia dupa toate verificarile, deci o pornire gresita
    // (alt server pe port, configuratie invalida) nu atinge directorul de date.
    // Portul accepta conexiuni abia dupa replay-ul AOF, ca inainte.
    static Database db(cfg);
    listen(listen_fd, 4096);

    Server server(cfg, db, loop, listen_fd, event_fd);
    server.arm();

    cout << "Server pornit (io_uring" << (tls ? ", TLS" : "") << ") pe " << cfg.bind << ":" << cfg.port << "...\n";
    static Watchdog watchdog(db);
    watchdog.start();

    // replicare CRDT catre SOMNIUM_PEERS (nimic fara peers)
    static Replicator replicator(db.replication_frontier(), db.replication_needed(), cfg, tls);
    replicator.start();

    while (true) {
        server.submit_backlog();
        if (!loop.wait([&server] { server.arm(); })) continue;
        server.reply();
        if (db.checkpoint_step()) server.queue_work(); // dupa raspunsuri; mai e de copiat: nu asteptam un eveniment
        server.sweep();
    }
}
