#include "replicator.h"
#include "aof_manager.h"
#include "eviction_manager.h"
#include "fs_util.h"
#include "snapshot_manager.h"
#include "../core/database.h"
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
#include <initializer_list>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <fcntl.h>
#include <openssl/err.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

namespace {
    constexpr uint64_t kMaxBatchBytes = 4ull << 20;
    constexpr long long kTickMs = 500;
    constexpr long long kMaxBackoffMs = 30000;
    constexpr std::chrono::seconds kIoTimeout{2};
    constexpr size_t kBeatWindow = 100;

    long long steady_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
    }

    void append(std::string& out, const std::initializer_list<std::string_view> args) {
        out += '*';
        out += std::to_string(args.size());
        for (const std::string_view a : args) {
            out += "\r\n$";
            out += std::to_string(a.size());
            out += "\r\n";
            out += a;
        }
        out += "\r\n";
    }

    // Octetii trimisi sau cititi; 0 = asteapta socketul pentru *want, -1 = conexiune pierduta
    int outcome(SSL* ssl, const int result, short* want) {
        if (result > 0) return result;
        const int why = SSL_get_error(ssl, result);
        *want = why == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT;
        return why == SSL_ERROR_WANT_READ || why == SSL_ERROR_WANT_WRITE ? 0 : -1;
    }
    int outcome(const ssize_t result, const short event, short* want) {
        if (result > 0) return static_cast<int>(result);
        *want = event;
        return result < 0 && (errno == EAGAIN || errno == EINTR) ? 0 : -1;
    }
    int write_some(const int fd, SSL* ssl, const std::string_view data, short* want) {
        if (ssl) return outcome(ssl, SSL_write(ssl, data.data(), static_cast<int>(data.size())), want);
        return outcome(::send(fd, data.data(), data.size(), MSG_NOSIGNAL), POLLOUT, want);
    }
    int read_some(const int fd, SSL* ssl, char* data, const int len, short* want) {
        if (ssl) return outcome(ssl, SSL_read(ssl, data, len), want);
        return outcome(::recv(fd, data, static_cast<size_t>(len), 0), POLLIN, want);
    }
} // namespace

Replicator::Replicator(io::EventLoop& loop, Database& db, const Config& cfg, SSL_CTX* tls)
    : loop_(loop), db_(db), node_id_(cfg.node_id), password_(cfg.password), tls_(tls), needs_(cfg.peers.size()) {
    // D3: cautarea unui nume opreste bucla, deci un server DNS mut are o secunda, nu 5 x 2
    ::setenv("RES_OPTIONS", "timeout:1 attempts:1", 0);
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
    for (const Peer& peer : peers_) publish(peer); // toate pozitiile, inainte sa se miste vreuna
    for (Peer& peer : peers_) run(peer);
}

io::Job Replicator::run(Peer& peer) {
    long long delay = kTickMs;
    for (;;) {
        if (delay) co_await loop_.sleep(std::chrono::milliseconds(delay));
        const auto before = std::pair(peer.offset, peer.unsent.size());
        const bool answered = co_await ship(peer);
        if (answered) {
            // PER-5: un batch tine o singura camera, deci restul pleaca imediat
            // cat timp avanseaza; heartbeat-ul se numara doar la ritmul normal
            delay = peer.lag > 0 && std::pair(peer.offset, peer.unsent.size()) != before ? 0 : kTickMs;
            if (delay) beat(peer);
        } else {
            delay = std::min(std::max(delay, kTickMs) * 2, kMaxBackoffMs); // backoff exponential
        }
        publish(peer);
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

    // un peer fara pozitie nu tine nimic: oricum primeste totul
    needs_[&peer - peers_.data()] = peer.file ? peer.file->number : UINT64_MAX;
    uint64_t oldest = UINT64_MAX;
    for (const auto& n : needs_) oldest = std::min(oldest, n.load());
    db_.replication_needed() = oldest;
}

// Un rand de lungime fixa, pe loc si prin ring: pe un disc ocupat, si o scriere in page cache
// poate astepta sute de ms. Un esec costa doar o retrimitere dupa restart
io::Task<bool> Replicator::save(Peer& peer) {
    if (peer.state < 0) peer.state = ::open(peer.state_file.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0600);
    std::string line = peer.file->path() + ' ' + std::to_string(peer.offset);
    line.resize(63, ' '); // cel mai lung are 61
    line += '\n';
    const int written = co_await loop_.write(peer.state, line, 0);
    co_return written == static_cast<int>(line.size());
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
    // o camera fara snapshot are totul in jurnal
    peer.unsent = db_.room_names();
    std::erase_if(peer.unsent, [](const std::string& name) { return !SnapshotManager::has_snapshot(name); });
    return true;
}

// Snapshot-ul si fisierul lui cold se citesc in flux: in RAM sta cel mult un batch. O cheie care
// apare de mai multe ori (SnapshotImage) pleaca de fiecare data, iar peer-ul pastreaza versiunea noua.
io::Task<bool> Replicator::ship_room(Peer& peer) {
    const std::string name = peer.unsent.back();
    // intai ROOM: un refuz (peer-ul are 3 camere active) costa un drum, nu o citire a camerei
    bool alive = co_await select_room(peer, name);
    bool accepted = peer.room == name, whole = false;
    LogPosition covered;
    // generatia cold numita de snapshot poate fi stearsa inainte sa o deschidem: atunci exista
    // deja un snapshot mai nou, deci camera se citeste inca o data
    for (int attempt = 0; attempt < 2 && alive && accepted && !whole; ++attempt) {
        SnapshotStream in(name);
        const bool valid = co_await in.verify(loop_, peer.pace);
        if (!valid) continue;
        covered = in.header().covered;
        const int cold = in.header().cold ? EvictionManager::open_file(name, in.header().generation) : -1;
        if (in.header().cold && cold < 0) continue;

        std::string out;
        size_t expected = 0;
        using Entry = SnapshotReader::Entry;
        using Status = SnapshotReader::Status;
        Entry e;
        Status st = Status::Complete;
        while (alive && accepted && st != Status::End) {
            st = in.next(&e);
            if (st == Status::NeedMore) {
                const bool filled = co_await in.fill(loop_);
                if (!filled) break;
                continue;
            }
            if (st == Status::Malformed) break;
            if (st == Status::Complete) {
                if (e.kind == Entry::Kind::Cold) {
                    std::optional<Record> r = co_await EvictionManager::read(loop_, cold, e.ref);
                    if (!r) break;
                    e.record = std::move(*r);
                }
                const Record& r = e.record;
                if (r.node_id == node_id_) {
                    const std::string ts = std::to_string(r.timestamp_ms), node = std::to_string(r.node_id);
                    if (e.kind == Entry::Kind::Tombstone) append(out, {"CRDTDEL", e.key, ts, node});
                    else append(out, {"CRDTMERGE", e.key, r.value, ts, node, std::to_string(r.expire_at)});
                    ++expected;
                }
                if (peer.pace.due(64 + e.key.size() + r.value.size())) {
                    const std::chrono::nanoseconds slice = co_await loop_.yield();
                    peer.pace.begin(slice);
                }
            }
            if (expected > 0 && (st == Status::End || out.size() >= kMaxBatchBytes)) {
                size_t acked = 0;
                alive = co_await deliver_to(peer, name, out, expected, &acked);
                accepted = acked == expected;
                out.clear();
                expected = 0;
            }
        }
        whole = st == Status::End;
        if (cold >= 0) ::close(cold);
    }
    if (!alive) {
        disconnect(peer);
        co_return false;
    }
    peer.unsent.pop_back();
    if (!accepted) { // ex. ROOMS FULL: celelalte camere isi incearca si ele randul
        peer.unsent.insert(peer.unsent.begin(), name);
        co_return true;
    }
    // D4: o camera ilizibila nu le opreste pe celelalte; din ea pleaca doar ce e in jurnal
    if (whole) peer.sent[name] = covered;
    else fprintf(stderr, "Replicare: snapshot-ul camerei '%s' nu poate fi citit; trimit doar jurnalul ei\n", name.c_str());
    if (peer.unsent.empty()) co_await save(peer);
    co_return true;
}

io::Task<bool> Replicator::ship(Peer& peer) {
    // frontiera se citeste INAINTE de jurnal: tot ce e sub ea e deja in fisierele citite
    const uint64_t frontier = db_.replication_frontier().load();
    struct stat sb{};
    uint64_t size = 0;
    bool last = false; // fisierul curent e cel in care se scrie acum
    for (;;) {
        if (!open_log(peer)) co_return false;
        // urmatorul se verifica inaintea marimii: un segment e definitiv din clipa in care exista
        // urmatorul. Stergerile merg de la cel mai vechi, deci daca fisierul curent inca exista,
        // lipsa urmatorului inseamna capatul jurnalului
        const AofFile next{peer.file->number + 1};
        last = ::stat(next.path().c_str(), &sb) != 0;
        if (last && ::stat(peer.file->path().c_str(), &sb) != 0) {
            // o rotatie si o stergere exact intre cele doua verificari, sau urmatorul e sters si el
            last = false;
            if (::stat(next.path().c_str(), &sb) != 0) {
                if (!resync(peer)) co_return false;
                continue;
            }
        }
        if (::fstat(peer.log, &sb) != 0) co_return false;
        size = static_cast<uint64_t>(sb.st_size);
        if (peer.offset > size) peer.offset = 0; // fisier trunchiat: retrimitem de la inceputul lui
        if (last || peer.offset < size) break;
        move_to(peer, next);
        co_await save(peer);
    }
    uint64_t end = size; // capatul jurnalului, masurat de la inceputul fisierului curent
    for (AofFile f{peer.file->number + 1}; ::stat(f.path().c_str(), &sb) == 0; ++f.number) {
        end += static_cast<uint64_t>(sb.st_size);
    }
    peer.lag = end - peer.offset; // si pentru un peer inaccesibil
    publish(peer);                 // vizibil si cat connect-ul asteapta (pana la kIoTimeout)

    if (peer.fd < 0) {
        const bool connected = co_await dial(peer);
        if (!connected) {
            disconnect(peer);
            if (peer.addresses) ::freeaddrinfo(peer.addresses); // poate s-a mutat
            peer.addresses = nullptr;
            co_return false;
        }
    }

    if (!peer.unsent.empty()) {
        const bool answered = co_await ship_room(peer);
        co_return answered;
    }

    // scrierile de trimis, toate dintr-o singura camera, si, dupa fiecare inregistrare,
    // cate raspunsuri trebuie confirmate pana la ea si offsetul de dupa ea
    std::string buf, out;
    std::string room; // camera batch-ului: a primei inregistrari proprii
    std::vector<std::pair<size_t, uint64_t>> marks;
    std::vector<std::string> t;
    size_t expected = 0, pos = 0;
    bool read_ok = true;
    bool misaligned = false; // prima inregistrare de la offset nu e RESP valid
    for (;;) {
        size_t next = 0;
        const resp::Status st = resp::parse(buf, pos, &next, &t);
        if (st == resp::Status::Malformed) {
            misaligned = pos == 0;
            break;
        }
        if (st == resp::Status::NeedMore) {
            const size_t had = buf.size();
            const uint64_t left = size - peer.offset - had;
            if (left == 0 || (pos > 0 && had >= kMaxBatchBytes)) break;
            // o inregistrare mai mare decat ce s-a citit: bucata se dubleaza pana incape
            const size_t more = std::min<uint64_t>(left, std::max(io::Pace::kStep, had - pos));
            buf.resize(had + more);
            read_ok = co_await io::read_all(loop_, peer.log, buf.data() + had, more, peer.offset + had);
            if (!read_ok) break;
            continue;
        }
        // v3: [room, CMD, args..., META, expire, ts, node]; headerul si
        // inregistrarile venite de la alti noduri doar avanseaza offsetul
        const size_t n = t.size();
        uint64_t node = 0;
        bool own = n >= 7 && t[n - 4] == "SOMNIUM-META" && fsutil::parse_u64(t[n - 1], &node) && node == node_id_;
        // PER-9: trimisa deja din snapshot. DEL-urile pleaca oricum: tombstone-ul lor poate sa fi
        // fost uitat inainte de snapshot (baza tine doar tombstone-urile inca existente)
        if (const auto it = own ? peer.sent.find(t[0]) : peer.sent.end(); it != peer.sent.end()) {
            const bool base = peer.file->base;
            const LogPosition at = base ? AOFManager::kInBase : LogPosition{peer.file->number, peer.offset + next};
            own = at > it->second || (!base && (t[1] == "DEL" || t[1] == "CRDTDEL"));
        }
        // PER-5: alta camera incepe batch-ul urmator, ca ROOM-ul ei sa fie confirmat inaintea scrierilor
        if (own && !room.empty() && t[0] != room) break;
        if (own) {
            room = t[0];
            std::string cmd = t[1];
            std::ranges::transform(cmd, cmd.begin(), ::toupper);
            if (cmd == "DEL" || cmd == "CRDTDEL") {
                append(out, {"CRDTDEL", t[2], t[n - 2], t[n - 1]});
                ++expected;
            } else {
                // SET si CRDTMERGE: o pereche; MSET: toate perechile, cu aceeasi versiune
                const size_t pairs_end = cmd == "MSET" ? n - 4 : (cmd == "SET" || cmd == "CRDTMERGE") ? 4 : 0;
                // o cheie repetata: doar ultima valoare; la versiuni egale, peer-ul o pastreaza pe prima
                std::unordered_set<std::string_view> seen;
                for (size_t i = pairs_end; i >= 4; i -= 2) {
                    if (pairs_end > 4 && !seen.insert(t[i - 2]).second) continue;
                    append(out, {"CRDTMERGE", t[i - 2], t[i - 1], t[n - 2], t[n - 1], t[n - 3]});
                    ++expected;
                }
            }
        }
        const size_t bytes = next - pos;
        pos = next;
        marks.emplace_back(expected, peer.offset + pos);
        if (peer.pace.due(bytes)) {
            const std::chrono::nanoseconds slice = co_await loop_.yield();
            peer.pace.begin(slice);
        }
    }
    if (read_ok && misaligned && peer.offset > 0) {
        // offsetul nu cade pe o inregistrare (fisierul de stare sau jurnalul au fost schimbate
        // din afara): fara asta replicarea s-ar opri pentru totdeauna, cu heartbeat-uri
        // sanatoase si lag crescator
        fprintf(stderr, "Replicare: %s:%s offset %llu nu e inceputul unei inregistrari; retrimit de la 0\n",
                peer.host.c_str(), peer.port.c_str(), static_cast<unsigned long long>(peer.offset));
        peer.offset = 0;
        co_await save(peer);
    }

    size_t acked = 0;
    bool alive = true;
    if (expected > 0) alive = co_await deliver_to(peer, room, out, expected, &acked);

    // la capatul jurnalului, frontiera (tine loc si de heartbeat), dar doar cu tot batch-ul
    // confirmat: ea promite ca scrierile de sub ea au ajuns, iar peer-ul ar respinge
    // reincercarea lor ca prea veche. Altfel, fara nimic de trimis, un PING.
    const bool reached_end = last && read_ok && (marks.empty() ? peer.offset : marks.back().second) == size;
    if (alive && acked == expected && (reached_end || expected == 0)) {
        size_t ok = 0;
        out.clear();
        if (reached_end) append(out, {"REPLFRONTIER", std::to_string(node_id_), std::to_string(frontier)});
        else append(out, {"PING"});
        alive = co_await deliver(peer, out, 1, &ok);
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
    if (peer.offset != before) co_await save(peer);
    peer.lag = end - peer.offset;
    co_return alive;
}

io::Task<bool> Replicator::dial(Peer& peer) {
    if (!peer.addresses) {
        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        if (::getaddrinfo(peer.host.c_str(), peer.port.c_str(), &hints, &peer.addresses) != 0) peer.addresses = nullptr;
    }
    for (const addrinfo* a = peer.addresses; a && peer.fd < 0; a = a->ai_next) {
        peer.fd = ::socket(a->ai_family, a->ai_socktype | SOCK_CLOEXEC | SOCK_NONBLOCK, a->ai_protocol);
        if (peer.fd < 0) continue;
        bool connected = ::connect(peer.fd, a->ai_addr, a->ai_addrlen) == 0;
        if (!connected && errno == EINPROGRESS) {
            // marginit: un peer care inghite SYN-urile ar tine altfel ~2 minute (tcp_syn_retries)
            const int ready = co_await loop_.poll(peer.fd, POLLOUT, kIoTimeout);
            int err = 0;
            socklen_t len = sizeof(err);
            connected = ready > 0 && ::getsockopt(peer.fd, SOL_SOCKET, SO_ERROR, &err, &len) == 0 && err == 0;
        }
        if (!connected) disconnect(peer);
    }
    if (peer.fd < 0) co_return false;
    peer.room.clear(); // conexiune noua: camera selectata e iar "default"
    const bool secured = co_await secure(peer);
    if (!secured) co_return false;
    const bool authenticated = co_await authenticate(peer);
    co_return authenticated;
}

// SEC-16: cu TLS, peer-ul trebuie sa prezinte certificatul clusterului, acelasi pe
// toate nodurile (ca parola): fara CA de configurat si fara verificarea numelui
io::Task<bool> Replicator::secure(Peer& peer) {
    if (!tls_) co_return true;
    peer.ssl = SSL_new(tls_);
    bool ok = peer.ssl && SSL_set_fd(peer.ssl, peer.fd) == 1;
    if (ok) SSL_set_mode(peer.ssl, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
    for (bool connected = false; ok && !connected;) {
        short want = 0;
        const int n = outcome(peer.ssl, SSL_connect(peer.ssl), &want);
        connected = n > 0;
        ok = n >= 0;
        if (n == 0) {
            const int ready = co_await loop_.poll(peer.fd, want, kIoTimeout);
            ok = ready > 0;
        }
    }
    if (ok) {
        X509* theirs = SSL_get1_peer_certificate(peer.ssl);
        ok = theirs && X509_cmp(theirs, SSL_CTX_get0_certificate(tls_)) == 0;
        X509_free(theirs);
    }
    if (!ok) fprintf(stderr, "Replicare: %s:%s nu prezinta certificatul clusterului (TLS)\n", peer.host.c_str(), peer.port.c_str());
    co_return ok;
}

// prima comanda pe o conexiune noua, cand nodurile au parola
io::Task<bool> Replicator::authenticate(Peer& peer) {
    if (password_.empty()) co_return true;
    size_t acked = 0;
    std::string out;
    append(out, {"AUTH", password_});
    const bool alive = co_await deliver(peer, out, 1, &acked);
    if (alive && acked == 1) co_return true;
    fprintf(stderr, "Replicare: %s:%s a refuzat autentificarea\n", peer.host.c_str(), peer.port.c_str());
    co_return false;
}

// PER-5: scrierile pleaca abia dupa +OK la ROOM. Intr-un singur pipeline, un ROOM
// refuzat (ex. ROOMS FULL la peer) le lasa sa cada in camera selectata inainte
io::Task<bool> Replicator::deliver_to(Peer& peer, const std::string& room, const std::string& out,
                                      const size_t expected, size_t* acked) {
    *acked = 0;
    bool alive = co_await select_room(peer, room);
    if (alive && peer.room == room) alive = co_await deliver(peer, out, expected, acked);
    co_return alive;
}

io::Task<bool> Replicator::select_room(Peer& peer, const std::string& room) {
    if (room == peer.room) co_return true;
    size_t ok = 0;
    std::string out;
    append(out, {"ROOM", room});
    const bool alive = co_await deliver(peer, out, 1, &ok);
    peer.room = alive && ok == 1 ? room : "";
    co_return alive;
}

io::Task<bool> Replicator::deliver(Peer& peer, const std::string& out, const size_t expected, size_t* acked) {
    *acked = 0;
    short want = 0;
    for (size_t sent = 0; sent < out.size();) {
        const int n = write_some(peer.fd, peer.ssl, std::string_view(out).substr(sent, io::Pace::kStep), &want);
        if (n < 0) co_return false;
        if (n == 0) {
            const int ready = co_await loop_.poll(peer.fd, want, kIoTimeout);
            if (ready <= 0) co_return false;
            continue;
        }
        sent += static_cast<size_t>(n);
        if (peer.pace.due(static_cast<size_t>(n))) {
            const std::chrono::nanoseconds slice = co_await loop_.yield();
            peer.pace.begin(slice);
        }
    }

    // raspunsurile la ROOM si CRDTMERGE sunt linii simple: "+..." sau "-..."
    std::string in;
    size_t pos = 0;
    bool failed = false;
    for (size_t seen = 0; seen < expected;) {
        const size_t crlf = in.find("\r\n", pos);
        if (crlf == std::string::npos) {
            if (in.size() - pos > 4096) co_return false; // raspunsurile sunt linii scurte: altceva nu e un peer
            in.erase(0, std::exchange(pos, 0));
            char chunk[16384];
            const int n = read_some(peer.fd, peer.ssl, chunk, sizeof(chunk), &want);
            if (n < 0) co_return false;
            if (n == 0) {
                const int ready = co_await loop_.poll(peer.fd, want, kIoTimeout);
                if (ready <= 0) co_return false;
                continue;
            }
            in.append(chunk, static_cast<size_t>(n));
            if (peer.pace.due(static_cast<size_t>(n))) {
                const std::chrono::nanoseconds slice = co_await loop_.yield();
                peer.pace.begin(slice);
            }
            continue;
        }
        failed = failed || in[pos] != '+';
        if (!failed) ++*acked;
        ++seen;
        pos = crlf + 2;
    }
    co_return true;
}
