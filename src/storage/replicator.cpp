#include "replicator.h"
#include "aof_manager.h"
#include "eviction_manager.h"
#include "fs_util.h"
#include "snapshot_manager.h"
#include "../core/resp.h"
#include "../server/metrics.h"
#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <numeric>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <fcntl.h>
#include <netdb.h>
#include <openssl/err.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

namespace {
    constexpr uint64_t kMaxBatchBytes = 4ull << 20;
    constexpr long long kTickMs = 500;
    constexpr long long kMaxBackoffMs = 30000;
    constexpr int kIoTimeoutMs = 2000;
    constexpr size_t kBeatWindow = 100;

    long long steady_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
    }

    std::string encode(const std::vector<std::string>& args) {
        std::string out = "*" + std::to_string(args.size()) + "\r\n";
        for (const std::string& a : args) out += "$" + std::to_string(a.size()) + "\r\n" + a + "\r\n";
        return out;
    }

    int connect_to(const std::string& host, const std::string& port) {
        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        addrinfo* res = nullptr;
        if (getaddrinfo(host.c_str(), port.c_str(), &hints, &res) != 0) return -1;

        int fd = -1;
        for (const addrinfo* a = res; a && fd < 0; a = a->ai_next) {
            // connect neblocant, marginit de poll: un peer care inghite SYN-urile
            // ar tine altfel thread-ul ~2 minute (tcp_syn_retries)
            fd = ::socket(a->ai_family, a->ai_socktype | SOCK_CLOEXEC | SOCK_NONBLOCK, a->ai_protocol);
            if (fd < 0) continue;
            bool connected = ::connect(fd, a->ai_addr, a->ai_addrlen) == 0;
            if (!connected && errno == EINPROGRESS) {
                pollfd pfd{fd, POLLOUT, 0};
                int err = 0;
                socklen_t len = sizeof(err);
                connected = ::poll(&pfd, 1, kIoTimeoutMs) == 1 &&
                            getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) == 0 && err == 0;
            }
            if (!connected) {
                ::close(fd);
                fd = -1;
            }
        }
        freeaddrinfo(res);
        if (fd >= 0) {
            // de aici I/O blocant, dar marginit si el in timp
            ::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL) & ~O_NONBLOCK);
            const timeval tv{kIoTimeoutMs / 1000, 0};
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        }
        return fd;
    }
} // namespace

Replicator::Replicator(const std::atomic<uint64_t>& frontier, std::atomic<uint64_t>& needed, const Config& cfg,
                       SSL_CTX* tls)
    : node_id_(cfg.node_id), password_(cfg.password), tls_(tls), frontier_(frontier), needed_(needed),
      needs_(cfg.peers.size()) {
    for (const auto& [host, port] : cfg.peers) {
        Peer peer;
        peer.host = host;
        peer.port = port;
        peer.state_file = "replication_" + peer.host + "_" + peer.port + ".offset";
        std::string file; // absent sau in formatul vechi (inode): de la zero
        std::ifstream(peer.state_file) >> file >> peer.offset;
        peer.file = AofFile::parse(file);
        peers_.push_back(std::move(peer));
    }
}

Replicator::~Replicator() {
    running_ = false;
    for (std::thread& worker : workers_) worker.join();
    for (Peer& peer : peers_) {
        disconnect(peer);
        if (peer.log >= 0) ::close(peer.log);
    }
}

void Replicator::disconnect(Peer& peer) {
    SSL_free(peer.ssl); // nullptr: nimic
    peer.ssl = nullptr;
    if (peer.fd >= 0) ::close(peer.fd);
    peer.fd = -1;
    ERR_clear_error(); // erorile TLS ale conexiunii inchise nu mai conteaza
}

void Replicator::start() {
    if (peers_.empty()) return;
    printf("Replicare: nodul %u trimite catre %zu peer(i)\n", node_id_, peers_.size());
    running_ = true;
    for (const Peer& peer : peers_) publish(peer); // toate pozitiile, inainte sa se miste vreuna
    for (Peer& peer : peers_) {
        workers_.emplace_back([this, &peer] {
            long long delay = kTickMs;
            while (running_) {
                std::this_thread::sleep_for(std::chrono::milliseconds(delay));
                const auto before = std::pair(peer.offset, peer.unsent.size());
                if (ship(peer)) {
                    // PER-5: un batch tine o singura camera, deci restul pleaca imediat
                    // cat timp avanseaza; heartbeat-ul se numara doar la ritmul normal
                    delay = peer.lag > 0 && std::pair(peer.offset, peer.unsent.size()) != before ? 0 : kTickMs;
                    if (delay) beat(peer);
                } else {
                    delay = std::min(std::max(delay, kTickMs) * 2, kMaxBackoffMs); // backoff exponential
                }
                publish(peer);
            }
        });
    }
}

void Replicator::beat(Peer& peer) {
    const long long now = steady_ms();
    if (peer.last_beat_ms != 0) {
        peer.intervals.push_back(static_cast<double>(now - peer.last_beat_ms));
        if (peer.intervals.size() > kBeatWindow) peer.intervals.pop_front();
    }
    peer.last_beat_ms = now;
}

void Replicator::publish(const Peer& peer) {
    double mean = static_cast<double>(kTickMs), stddev = 0;
    if (!peer.intervals.empty()) {
        mean = std::accumulate(peer.intervals.begin(), peer.intervals.end(), 0.0) / peer.intervals.size();
        double var = 0;
        for (const double d : peer.intervals) var += (d - mean) * (d - mean);
        stddev = std::sqrt(var / peer.intervals.size());
    }
    publish_peer(peer.host + ":" + peer.port, mean, stddev, peer.last_beat_ms, peer.lag);

    // un peer fara pozitie nu tine nimic: oricum primeste totul. Pozitiile doar cresc, deci un
    // minim calculat in acelasi timp de alt thread poate fi doar prea mic
    needs_[&peer - peers_.data()] = peer.file ? peer.file->number : UINT64_MAX;
    uint64_t oldest = UINT64_MAX;
    for (const auto& n : needs_) oldest = std::min(oldest, n.load());
    needed_ = oldest;
}

void Replicator::save(const Peer& peer) {
    const std::string tmp = peer.state_file + ".tmp";
    {
        std::ofstream f(tmp, std::ios::trunc);
        f << peer.file->path() << ' ' << peer.offset << '\n';
        if (!f) return;
    }
    ::rename(tmp.c_str(), peer.state_file.c_str());
}

void Replicator::move_to(Peer& peer, const AofFile file) {
    if (peer.log >= 0) ::close(peer.log);
    peer.log = -1;
    peer.file = file;
    peer.offset = 0;
}

bool Replicator::open_log(Peer& peer) {
    if (peer.log >= 0) return true;
    if (peer.file) {
        peer.log = ::open(peer.file->path().c_str(), O_RDONLY | O_CLOEXEC);
        if (peer.log >= 0 || errno != ENOENT) return peer.log >= 0;
    }
    return resync(peer); // fara pozitie, sau fisierul ei a fost sters
}

// Merge-urile sunt idempotente, deci ce are deja peer-ul se poate trimite inca o data.
bool Replicator::resync(Peer& peer) {
    std::vector<AofFile> live, stale;
    std::string error;
    if (!list_aof(&live, &stale, &error) || live.empty()) return false;
    const int log = ::open(live.front().path().c_str(), O_RDONLY | O_CLOEXEC);
    if (log < 0) return false;
    if (peer.file) {
        fprintf(stderr, "Replicare: %s:%s a ramas in urma jurnalului pastrat (SOMNIUM_REPL_BACKLOG_BYTES); retrimit "
                "totul. Stergerile deja uitate nu mai ajung la el: daca a lipsit mult, trebuie golit\n",
                peer.host.c_str(), peer.port.c_str());
    }
    move_to(peer, live.front());
    peer.log = log;
    publish(peer); // de aici jurnalul e fixat; abia apoi snapshot-urile
    peer.sent.clear();
    peer.unsent.clear();
    for (const auto& [name, covered] : SnapshotManager::list()) peer.unsent.push_back(name);
    return true;
}

// Snapshot-ul si fisierul lui cold se citesc in flux: in RAM sta cel mult un batch. O cheie care
// apare de mai multe ori (SnapshotImage) pleaca de fiecare data, iar peer-ul pastreaza versiunea noua.
bool Replicator::ship_room(Peer& peer) {
    const std::string name = peer.unsent.back();
    // intai ROOM: un refuz (peer-ul are 3 camere active) costa un drum, nu o citire a camerei
    bool alive = select_room(peer, name);
    bool accepted = peer.room == name, whole = false;
    LogPosition covered;
    // generatia cold numita de snapshot poate fi stearsa inainte sa o deschidem: atunci exista
    // deja un snapshot mai nou, deci camera se citeste inca o data
    for (int attempt = 0; attempt < 2 && alive && accepted && !whole; ++attempt) {
        SnapshotStream in(name);
        if (!in.valid()) continue;
        covered = in.header().covered;
        const int cold = in.header().cold ? EvictionManager::open_file(name, in.header().generation) : -1;
        if (in.header().cold && cold < 0) continue;

        std::string out;
        size_t expected = 0;
        const auto flush = [&] {
            size_t acked = 0;
            if (expected > 0) {
                alive = deliver_to(peer, name, out, expected, &acked);
                accepted = acked == expected;
            }
            out.clear();
            expected = 0;
        };
        using Entry = SnapshotReader::Entry;
        using Status = SnapshotReader::Status;
        Entry e;
        Status st = Status::Complete;
        while (alive && accepted && (st = in.next(&e)) == Status::Complete) {
            if (e.kind == Entry::Kind::Cold) {
                std::optional<Record> r = EvictionManager::read(cold, e.ref);
                if (!r) break;
                e.record = std::move(*r);
            }
            const Record& r = e.record;
            if (r.node_id != node_id_) continue;
            const std::string ts = std::to_string(r.timestamp_ms), node = std::to_string(r.node_id);
            out += e.kind == Entry::Kind::Tombstone
                       ? encode({"CRDTDEL", e.key, ts, node})
                       : encode({"CRDTMERGE", e.key, r.value, ts, node, std::to_string(r.expire_at)});
            ++expected;
            if (out.size() >= kMaxBatchBytes) flush();
        }
        if (alive && accepted) flush();
        whole = st == Status::End;
        if (cold >= 0) ::close(cold);
    }
    if (!alive) {
        disconnect(peer);
        return false;
    }
    peer.unsent.pop_back();
    if (!accepted) { // ex. ROOMS FULL: celelalte camere isi incearca si ele randul
        peer.unsent.insert(peer.unsent.begin(), name);
        return true;
    }
    // D4: o camera ilizibila nu le opreste pe celelalte; din ea pleaca doar ce e in jurnal
    if (whole) peer.sent[name] = covered;
    else fprintf(stderr, "Replicare: snapshot-ul camerei '%s' nu poate fi citit; trimit doar jurnalul ei\n", name.c_str());
    if (peer.unsent.empty()) save(peer);
    return true;
}

bool Replicator::ship(Peer& peer) {
    // frontiera se citeste INAINTE de jurnal: tot ce e sub ea e deja in fisierele citite
    const uint64_t frontier = frontier_.load();
    struct stat sb{};
    uint64_t size = 0;
    bool last = false; // fisierul curent e cel in care se scrie acum
    for (;;) {
        if (!open_log(peer)) return false;
        // urmatorul se verifica inaintea marimii: un segment e definitiv din clipa in care exista
        // urmatorul. Stergerile merg de la cel mai vechi, deci daca fisierul curent inca exista,
        // lipsa urmatorului inseamna capatul jurnalului
        const AofFile next{peer.file->number + 1};
        last = ::stat(next.path().c_str(), &sb) != 0;
        if (last && ::stat(peer.file->path().c_str(), &sb) != 0) {
            // o rotatie si o stergere exact intre cele doua verificari, sau urmatorul e sters si el
            last = false;
            if (::stat(next.path().c_str(), &sb) != 0) {
                if (!resync(peer)) return false;
                continue;
            }
        }
        if (::fstat(peer.log, &sb) != 0) return false;
        size = static_cast<uint64_t>(sb.st_size);
        if (peer.offset > size) peer.offset = 0; // fisier trunchiat: retrimitem de la inceputul lui
        if (last || peer.offset < size) break;
        move_to(peer, next);
        save(peer);
    }
    uint64_t end = size; // capatul jurnalului, masurat de la inceputul fisierului curent
    for (AofFile f{peer.file->number + 1}; ::stat(f.path().c_str(), &sb) == 0; ++f.number) {
        end += static_cast<uint64_t>(sb.st_size);
    }
    peer.lag = end - peer.offset; // si pentru un peer inaccesibil
    publish(peer);                 // vizibil si cat connect-ul asteapta (pana la kIoTimeoutMs)

    if (peer.fd < 0) {
        peer.fd = connect_to(peer.host, peer.port);
        peer.room.clear(); // conexiune noua: camera selectata e iar "default"
        if (peer.fd >= 0 && (!secure(peer) || !authenticate(peer))) disconnect(peer);
        if (peer.fd < 0) return false;
    }

    if (!peer.unsent.empty()) return ship_room(peer);

    std::string buf(std::min(size - peer.offset, kMaxBatchBytes), '\0');
    bool read_ok = fsutil::pread_all(peer.log, buf.data(), buf.size(), static_cast<off_t>(peer.offset));

    // scrierile de trimis, toate dintr-o singura camera, si, dupa fiecare inregistrare,
    // cate raspunsuri trebuie confirmate pana la ea si offsetul de dupa ea
    std::string out;
    std::string room; // camera batch-ului: a primei inregistrari proprii
    std::vector<std::pair<size_t, uint64_t>> marks;
    bool misaligned = false; // prima inregistrare de la offset nu e RESP valid
    const auto build = [&] {
        size_t expected = 0, pos = 0, end = 0;
        std::vector<std::string> t;
        out.clear();
        room.clear();
        marks.clear();
        resp::Status st;
        while ((st = resp::parse(buf, pos, &end, &t)) == resp::Status::Complete) {
            // v3: [room, CMD, args..., META, expire, ts, node]; headerul si
            // inregistrarile venite de la alti noduri doar avanseaza offsetul
            const size_t n = t.size();
            uint64_t node = 0;
            bool own = n >= 7 && t[n - 4] == "SOMNIUM-META" && fsutil::parse_u64(t[n - 1], &node) &&
                             node == node_id_;
            // PER-9: trimisa deja din snapshot. DEL-urile pleaca oricum: tombstone-ul lor poate sa fi
            // fost uitat inainte de snapshot (baza tine doar tombstone-urile inca existente)
            if (const auto it = own ? peer.sent.find(t[0]) : peer.sent.end(); it != peer.sent.end()) {
                const bool base = peer.file->base;
                const LogPosition at = base ? AOFManager::kInBase : LogPosition{peer.file->number, peer.offset + end};
                own = at > it->second || (!base && (t[1] == "DEL" || t[1] == "CRDTDEL"));
            }
            // PER-5: alta camera incepe batch-ul urmator, ca ROOM-ul ei sa fie confirmat inaintea scrierilor
            if (own && !room.empty() && t[0] != room) break;
            pos = end;
            if (own) {
                room = t[0];
                std::string cmd = t[1];
                std::ranges::transform(cmd, cmd.begin(), ::toupper);
                const auto send = [&](const std::vector<std::string>& command) {
                    out += encode(command);
                    ++expected;
                };
                if (cmd == "DEL" || cmd == "CRDTDEL") {
                    send({"CRDTDEL", t[2], t[n - 2], t[n - 1]});
                } else {
                    // SET si CRDTMERGE: o pereche; MSET: toate perechile, cu aceeasi versiune
                    const size_t pairs_end = cmd == "MSET" ? n - 4 : (cmd == "SET" || cmd == "CRDTMERGE") ? 4 : 0;
                    // o cheie repetata: doar ultima valoare; la versiuni egale, peer-ul o pastreaza pe prima
                    std::unordered_set<std::string_view> seen;
                    for (size_t i = pairs_end; i >= 4; i -= 2) {
                        if (!seen.insert(t[i - 2]).second) continue;
                        send({"CRDTMERGE", t[i - 2], t[i - 1], t[n - 2], t[n - 1], t[n - 3]});
                    }
                }
            }
            marks.emplace_back(expected, peer.offset + pos);
        }
        misaligned = pos == 0 && st == resp::Status::Malformed;
        return expected;
    };
    size_t expected = read_ok ? build() : 0;
    while (read_ok && marks.empty() && !misaligned && buf.size() < size - peer.offset) {
        // o inregistrare mai mare decat un batch: bufferul se dubleaza pana incape, nu tot restul fisierului
        buf.assign(std::min(size - peer.offset, 2 * buf.size()), '\0');
        read_ok = fsutil::pread_all(peer.log, buf.data(), buf.size(), static_cast<off_t>(peer.offset));
        expected = read_ok ? build() : 0;
    }
    if (read_ok && misaligned && peer.offset > 0) {
        // offsetul nu cade pe o inregistrare (fisierul de stare sau jurnalul au fost schimbate
        // din afara): fara asta replicarea s-ar opri pentru totdeauna, cu heartbeat-uri
        // sanatoase si lag crescator
        fprintf(stderr, "Replicare: %s:%s offset %llu nu e inceputul unei inregistrari; retrimit de la 0\n",
                peer.host.c_str(), peer.port.c_str(), static_cast<unsigned long long>(peer.offset));
        peer.offset = 0;
        save(peer);
    }

    size_t acked = 0;
    bool alive = true;
    if (expected > 0) alive = deliver_to(peer, room, out, expected, &acked);

    // la capatul jurnalului, frontiera (tine loc si de heartbeat), dar doar cu tot batch-ul
    // confirmat: ea promite ca scrierile de sub ea au ajuns, iar peer-ul ar respinge
    // reincercarea lor ca prea veche. Altfel, fara nimic de trimis, un PING.
    const bool reached_end = last && read_ok && (marks.empty() ? peer.offset : marks.back().second) == size;
    if (alive && acked == expected && (reached_end || expected == 0)) {
        size_t ok = 0;
        alive = deliver(peer, reached_end ? encode({"REPLFRONTIER", std::to_string(node_id_), std::to_string(frontier)})
                                          : encode({"PING"}), 1, &ok);
    }
    if (!alive) {
        disconnect(peer);
        acked = 0;
    }

    const uint64_t before = peer.offset;
    for (const auto& [replies, offset] : marks) {
        if (replies > acked) break; // de aici incolo, la urmatoarea caravana
        peer.offset = offset;
    }
    if (peer.offset != before) save(peer);
    peer.lag = end - peer.offset;
    return alive;
}

// SEC-16: cu TLS, peer-ul trebuie sa prezinte certificatul clusterului, acelasi pe
// toate nodurile (ca parola): fara CA de configurat si fara verificarea numelui
bool Replicator::secure(Peer& peer) {
    if (!tls_) return true;
    peer.ssl = SSL_new(tls_);
    bool ok = peer.ssl && SSL_set_fd(peer.ssl, peer.fd) == 1 && SSL_connect(peer.ssl) == 1;
    if (ok) {
        X509* theirs = SSL_get1_peer_certificate(peer.ssl);
        ok = theirs && X509_cmp(theirs, SSL_CTX_get0_certificate(tls_)) == 0;
        X509_free(theirs);
    }
    if (!ok) fprintf(stderr, "Replicare: %s:%s nu prezinta certificatul clusterului (TLS)\n", peer.host.c_str(), peer.port.c_str());
    return ok;
}

// prima comanda pe o conexiune noua, cand nodurile au parola
bool Replicator::authenticate(Peer& peer) {
    if (password_.empty()) return true;
    size_t acked = 0;
    if (deliver(peer, encode({"AUTH", password_}), 1, &acked) && acked == 1) return true;
    fprintf(stderr, "Replicare: %s:%s a refuzat autentificarea\n", peer.host.c_str(), peer.port.c_str());
    return false;
}

// PER-5: scrierile pleaca abia dupa +OK la ROOM. Intr-un singur pipeline, un ROOM
// refuzat (ex. ROOMS FULL la peer) le lasa sa cada in camera selectata inainte
bool Replicator::deliver_to(Peer& peer, const std::string& room, const std::string& out, const size_t expected,
                            size_t* acked) {
    *acked = 0;
    if (!select_room(peer, room)) return false;
    return peer.room != room || deliver(peer, out, expected, acked);
}

bool Replicator::select_room(Peer& peer, const std::string& room) {
    if (room == peer.room) return true;
    size_t ok = 0;
    const bool alive = deliver(peer, encode({"ROOM", room}), 1, &ok);
    peer.room = alive && ok == 1 ? room : "";
    return alive;
}

bool Replicator::deliver(Peer& peer, const std::string& out, const size_t expected, size_t* acked) {
    const bool sent = peer.ssl ? SSL_write(peer.ssl, out.data(), static_cast<int>(out.size())) > 0
                               : fsutil::write_all(peer.fd, out.data(), out.size());
    if (!sent) return false;

    // raspunsurile la ROOM si CRDTMERGE sunt linii simple: "+..." sau "-..."
    std::string in;
    size_t pos = 0;
    bool failed = false;
    *acked = 0;
    for (size_t seen = 0; seen < expected;) {
        const size_t crlf = in.find("\r\n", pos);
        if (crlf == std::string::npos) {
            if (in.size() - pos > 4096) return false; // raspunsurile sunt linii scurte: altceva nu e un peer
            char chunk[4096];
            const ssize_t n = peer.ssl ? SSL_read(peer.ssl, chunk, sizeof(chunk)) : ::recv(peer.fd, chunk, sizeof(chunk), 0);
            if (n <= 0) return false;
            in.append(chunk, static_cast<size_t>(n));
            continue;
        }
        failed = failed || in[pos] != '+';
        if (!failed) ++*acked;
        ++seen;
        pos = crlf + 2;
    }
    return true;
}
