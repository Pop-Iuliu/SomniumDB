#include "aof_manager.h"
#include "fs_util.h"
#include "../core/resp.h"
#include "../server/metrics.h"
#include <algorithm>
#include <cstdio>
#include <cerrno>
#include <charconv>
#include <cstdlib>
#include <chrono>
#include <cstring>
#include <climits>
#include <thread>
#include <fcntl.h>
#include <sys/stat.h>

namespace {
    constexpr char kAofPath[] = "appendonly.aof";
    constexpr char kAofHeader[] = "*2\r\n$11\r\nSOMNIUM-AOF\r\n$1\r\n3\r\n";
    constexpr char kMagicToken[] = "SOMNIUM-AOF";
    constexpr char kMetaToken[] = "SOMNIUM-META";
    constexpr int kAofVersion = 3;
    constexpr size_t kFlushBytes = 1 << 16; // peste atat, append() scrie singur

    // comenzi de scriere: doar ele apar in AOF (in ambele formate vechi)
    bool is_write_cmd(const std::string& c) {
        return c == "SET" || c == "DEL" || c == "CRDTMERGE";
    }

    enum class Fmt { Undetected, V3, V2, V1 };

    // din tokens in structura de mutatie, in functie de format
    bool build_record(const Fmt fmt, const std::vector<std::string>& tokens, AofRecord* rec) {
        if (fmt == Fmt::V3) {
            // [room, CMD, args..., META, expire, ts, node]
            if (tokens.size() < 5) return false;
            const size_t n = tokens.size();
            if (tokens[n - 4] != kMetaToken) return false;
            if (!fsutil::parse_i64(tokens[n - 3], &rec->expire_at)) return false;
            if (!fsutil::parse_u64(tokens[n - 2], &rec->timestamp_ms)) return false;
            uint64_t node = 0;
            if (!fsutil::parse_u64(tokens[n - 1], &node) || node > UINT32_MAX) return false;
            rec->node_id = static_cast<uint32_t>(node);
            rec->room = tokens[0];
            rec->args.assign(tokens.begin() + 1, tokens.end() - 4);
        } else if (fmt == Fmt::V2) {
            if (tokens.empty()) return false;
            rec->room = tokens[0];
            rec->args.assign(tokens.begin() + 1, tokens.end());
            // v2 nu serializa meta: expirarea si versiunea CRDT sunt necunoscute
            rec->expire_at = 0;
            rec->timestamp_ms = 0;
            rec->node_id = 1;
        } else { // V1
            rec->room = "default";
            rec->args = tokens;
            rec->expire_at = 0;
            rec->timestamp_ms = 0;
            rec->node_id = 1;
        }
        return true;
    }
} // namespace

AOFManager::AOFManager(const Config& cfg)
    : sync_policy_(cfg.aof_sync),
      sync_interval_ms_(cfg.aof_sync_interval_ms),
      sync_delay_ms_(cfg.aof_sync_delay_ms),
      rewrite_min_(cfg.aof_rewrite_min_bytes) {
    next_attempt_ = std::chrono::steady_clock::now() + std::chrono::milliseconds(sync_interval_ms_);
    if (sync_policy_ == SyncPolicy::Everysec) {
        sync_thread_ = std::thread([this] { sync_worker(); });
    }
}

void AOFManager::publish_sizes() const {
    global_metrics.aof_bytes.store(size_.load(std::memory_order_relaxed), std::memory_order_relaxed);
    global_metrics.aof_base_bytes.store(base_size_.load(std::memory_order_relaxed), std::memory_order_relaxed);
}

AOFManager::~AOFManager() {
    flush();
    stop_sync_worker();
    std::lock_guard lock(mutex_);
    if (fd_ >= 0) {
        if (sync_policy_ != SyncPolicy::Off && size_.load(std::memory_order_relaxed) > synced_) {
            fsutil::sync_fd(fd_);
        }
        ::close(fd_);
        fd_ = -1;
    }
    if (rewrite_fd_ >= 0) {
        ::close(rewrite_fd_);
        rewrite_fd_ = -1;
        ::unlink("appendonly.aof.tmp");
    }
}

const char* AOFManager::policy_name() const {
    switch (sync_policy_) {
        case SyncPolicy::Always: return "always";
        case SyncPolicy::Everysec: return "everysec";
        default: return "no";
    }
}

long long AOFManager::now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

void AOFManager::encode(std::string& out, const std::string& room, const std::vector<std::string>& args,
                        const long long expire_at, const uint64_t timestamp_ms, const uint32_t node_id) {
    // scris direct in spatiul rezervat pentru cazul cel mai lung, apoi taiat la lungimea
    // reala: un append per token costa mai mult decat octetii copiati
    constexpr size_t kDigits = 20;                // un intreg pe 64 de biti, cu semn
    constexpr size_t kBulk = 1 + kDigits + 2 + 2; // "$<lungime>\r\n" si "\r\n"-ul de dupa octeti
    const size_t bulks = args.size() + 5;         // room + comanda + argumente + 4 tokenuri de meta
    size_t bound = kBulk + bulks * kBulk + room.size() + sizeof(kMetaToken) + 3 * kDigits;
    for (const auto& a : args) bound += a.size();

    const size_t start = out.size();
    out.resize(start + bound);
    char* p = out.data() + start;
    const auto number = [&p](const auto v) { p = std::to_chars(p, p + kDigits, v).ptr; };
    const auto crlf = [&p] {
        *p++ = '\r';
        *p++ = '\n';
    };
    const auto bulk = [&](const std::string_view v) {
        *p++ = '$';
        number(v.size());
        crlf();
        p = std::copy(v.begin(), v.end(), p);
        crlf();
    };
    const auto bulk_number = [&bulk](const auto v) {
        char digits[kDigits];
        bulk({digits, std::to_chars(digits, digits + kDigits, v).ptr});
    };

    *p++ = '*';
    number(bulks);
    crlf();
    bulk(room);
    for (const auto& a : args) bulk(a);
    bulk(kMetaToken);
    bulk_number(expire_at);
    bulk_number(timestamp_ms);
    bulk_number(node_id);
    out.resize(static_cast<size_t>(p - out.data()));
}

std::string AOFManager::encode_record(const AofRecord& rec) {
    std::string out;
    encode(out, rec.room, rec.args, rec.expire_at, rec.timestamp_ms, rec.node_id);
    return out;
}

void AOFManager::publish_sync_locked() const {
    const uint64_t size = size_.load(std::memory_order_relaxed);
    global_metrics.aof_synced_bytes.store(synced_, std::memory_order_relaxed);
    global_metrics.aof_pending_bytes.store(size > synced_ ? size - synced_ : 0, std::memory_order_relaxed);
    global_metrics.aof_generation.store(generation_, std::memory_order_relaxed);
    global_metrics.aof_last_sync_epoch_ms.store(static_cast<uint64_t>(std::max(0LL, last_sync_epoch_ms_)),
                                                std::memory_order_relaxed);
}

void AOFManager::note_append_wait(const std::chrono::steady_clock::time_point start) const {
    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start).count();
    global_metrics.aof_append_lock_wait_us.store(static_cast<uint64_t>(us < 0 ? 0 : us), std::memory_order_relaxed);
    if (us >= 50000) global_metrics.aof_append_lock_waits_slow.fetch_add(1, std::memory_order_relaxed);
}

void AOFManager::bump_generation_locked() {
    ++generation_;
}

bool AOFManager::sync_fd_delayed(const int fd) const {
    if (sync_delay_ms_ > 0) std::this_thread::sleep_for(std::chrono::milliseconds(sync_delay_ms_));
    for (;;) {
        if (::fdatasync(fd) == 0) return true;
        if (errno != EINTR) return false;
    }
}

bool AOFManager::sync_locked(const int fd) {
    const auto t0 = std::chrono::steady_clock::now();
    if (!sync_fd_delayed(fd)) {
        healthy_ = false;
        fprintf(stderr, "AOF: fdatasync a esuat: %s (persistenta suspecta!)\n", strerror(errno));
        return false;
    }
    const auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - t0).count();
    global_metrics.aof_sync_duration_us.store(static_cast<uint64_t>(dur_us < 0 ? 0 : dur_us), std::memory_order_relaxed);
    last_sync_epoch_ms_ = now_ms();
    if (fd == fd_) synced_ = size_.load(std::memory_order_relaxed);
    publish_sync_locked();
    return true;
}

void AOFManager::stop_sync_worker() {
    {
        std::lock_guard lock(mutex_);
        sync_stop_ = true;
    }
    sync_cv_.notify_all();
    if (sync_thread_.joinable()) sync_thread_.join();
}

void AOFManager::sync_worker() {
    std::unique_lock lock(mutex_);
    while (true) {
        if (fd_ < 0 || size_.load(std::memory_order_relaxed) <= synced_) {
            if (sync_stop_) break;
            sync_cv_.wait(lock, [&] {
                return sync_stop_ || (fd_ >= 0 && size_.load(std::memory_order_relaxed) > synced_);
            });
            continue;
        }
        const auto now = std::chrono::steady_clock::now();
        if (!sync_stop_ && now < next_attempt_) {
            sync_cv_.wait_until(lock, next_attempt_, [&] { return sync_stop_; });
            continue;
        }

        const uint64_t generation = generation_;
        const uint64_t offset = size_.load(std::memory_order_relaxed);
        const int dupfd = fd_ >= 0 ? ::fcntl(fd_, F_DUPFD_CLOEXEC, 0) : -1;
        const auto started = std::chrono::steady_clock::now();
        lock.unlock();

        global_metrics.aof_sync_inflight.store(1, std::memory_order_release);
        const bool ok = dupfd >= 0 && sync_fd_delayed(dupfd);
        const int sync_errno = errno;
        const auto dur_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - started).count();
        if (dupfd >= 0) ::close(dupfd);

        lock.lock();
        global_metrics.aof_sync_inflight.store(0, std::memory_order_release);
        global_metrics.aof_sync_duration_us.store(static_cast<uint64_t>(dur_us < 0 ? 0 : dur_us),
                                                  std::memory_order_relaxed);
        if (dur_us > sync_interval_ms_ * 1000) {
            global_metrics.aof_sync_overruns.fetch_add(1, std::memory_order_relaxed);
        }
        // doar generatia capturata: un fd inlocuit intre timp nu marcheaza fisierul nou
        if (dupfd >= 0 && generation == generation_) {
            if (!ok) {
                healthy_ = false;
                fprintf(stderr, "AOF: fdatasync a esuat: %s (persistenta suspecta!)\n", strerror(sync_errno));
            } else if (offset > synced_) {
                synced_ = offset;
                last_sync_epoch_ms_ = now_ms();
            }
        }
        publish_sync_locked();

        auto next = started + std::chrono::milliseconds(sync_interval_ms_);
        const auto finished = std::chrono::steady_clock::now();
        if (next < finished) next = finished;
        next_attempt_ = next;
    }
}

// prima eroare dintr-un sir se logheaza; fiecare reincercare ar fi o linie
void AOFManager::report_locked(const char* what) {
    if (failure_logged_) return;
    failure_logged_ = true;
    fprintf(stderr, "AOF: %s: %s (scrierile sunt refuzate pana cand reuseste)\n", what, strerror(errno));
}

// Deschide appendonly.aof. Un fisier gol primeste headerul v3, ca deschiderile viitoare
// (si o redeschidere dupa o eroare) sa nu mai ghiceasca nimic din continut.
bool AOFManager::open_locked() {
    fd_ = ::open(kAofPath, O_WRONLY | O_CREAT | O_APPEND, 0600);
    if (fd_ < 0) {
        healthy_ = false;
        report_locked("nu pot deschide appendonly.aof");
        return false;
    }
    bump_generation_locked();

    // PER-4: dimensiunea reala, si la o redeschidere (pornire cu AOF-ul nescriibil, scriere
    // esuata): o valoare veche muta coada copiata de rescriere in mijlocul istoricului.
    // Ca Redis, dimensiunea de la deschidere e baza pentru rescrierea automata.
    struct stat sb{};
    if (::fstat(fd_, &sb) != 0) {
        healthy_ = false;
        report_locked("fstat esuat pe appendonly.aof");
        ::close(fd_);
        fd_ = -1;
        return false;
    }
    size_ = static_cast<uint64_t>(sb.st_size);
    base_size_ = size_.load();
    publish_sizes();
    if (sb.st_size != 0) return true;
    size_ = sizeof(kAofHeader) - 1;
    if (!fsutil::write_all(fd_, kAofHeader, sizeof(kAofHeader) - 1) || !sync_locked(fd_)) {
        healthy_ = false;
        report_locked("nu pot scrie headerul v3");
        if (::ftruncate(fd_, 0) != 0) { // un header partial ar face fisierul ilizibil la replay
            fprintf(stderr, "AOF: headerul partial nu poate fi sters: %s\n", strerror(errno));
        }
        ::close(fd_);
        fd_ = -1;
        size_ = 0;
        return false;
    }
    fsutil::sync_dir();
    return true;
}

bool AOFManager::open_file() {
    std::lock_guard lock(mutex_);
    if (fd_ >= 0) return true;
    if (!open_locked()) return false;

    // continutul deja pe disc e baza; coada pierduta la crash e contractul everysec
    synced_ = size_.load(std::memory_order_relaxed);
    publish_sync_locked();
    if (sync_policy_ == SyncPolicy::Everysec) {
        printf("AOF: format v3, politica durabilitate: everysec (thread dedicat, interval %lld ms)\n",
               sync_interval_ms_);
    } else {
        printf("AOF: format v3, politica durabilitate: %s\n", policy_name());
    }
    return true;
}

bool AOFManager::append(const std::string& room_name, const std::vector<std::string>& args,
                        const long long expire_at, const uint64_t timestamp_ms, const uint32_t node_id) {
    // pending_, replaying_ si torn_ sunt doar ale thread-ului de comenzi: fara mutex pana la flush
    if (replaying_ || torn_) return false;
    encode(pending_, room_name, args, expire_at, timestamp_ms, node_id);
    // un pipeline de mutatii mari nu aduna in RAM mai mult de atat
    return pending_.size() < kFlushBytes || flush();
}

bool AOFManager::flush() {
    retried_ = false;
    // fara fisier deschis, si un lot gol incearca deschiderea: writable() se bazeaza pe ea
    if (pending_.empty() && fd_ >= 0) return true;
    if (torn_) return false; // nimic dupa o inregistrare rupta, pana la o rescriere
    const auto wait_t0 = std::chrono::steady_clock::now();
    std::lock_guard lock(mutex_);
    note_append_wait(wait_t0);

    // thread-ul de sync doarme fara termen doar cat nu are nimic de sincronizat: numai
    // atunci are nevoie de semnal (altfel fiecare flush l-ar trezi degeaba)
    const bool sync_idle = fd_ < 0 || size_.load(std::memory_order_relaxed) <= synced_;

    if (fd_ < 0) {
        if (!open_locked()) return false;
        synced_ = 0; // ce a scris fd-ul vechi poate sa nu fi ajuns pe disc
        healthy_ = true;
    }

    size_t written = 0;
    const size_t bytes = pending_.size();
    if (!fsutil::write_all(fd_, pending_.data(), bytes, &written)) {
        healthy_ = false;
        report_locked("scriere esuata");
        // o scriere partiala (ENOSPC, EFBIG) lasa o inregistrare rupta: replay-ul ar lua tot
        // ce se adauga dupa ea drept coada incompleta si ar trunchia-o. Taiem acum tot ce a
        // scris acest flush (O_APPEND: a inceput la capatul fisierului, deci sunt ultimii
        // `written` octeti)
        struct stat sb{};
        if (written > 0 &&
            (::fstat(fd_, &sb) != 0 || ::ftruncate(fd_, sb.st_size - static_cast<off_t>(written)) != 0)) {
            fprintf(stderr, "AOF: inregistrarea partiala nu poate fi taiata: %s (append oprit pana la "
                            "o rescriere)\n", strerror(errno));
            torn_ = true;
        }
        ::close(fd_);
        fd_ = -1;
        bump_generation_locked();
        publish_sync_locked();
        return false;
    }
    failure_logged_ = false;
    pending_.clear();
    if (pending_.capacity() > 4 * kFlushBytes) pending_.shrink_to_fit(); // o valoare uriasa nu ramane alocata
    size_.fetch_add(bytes, std::memory_order_relaxed);
    publish_sizes();
    publish_sync_locked();

    switch (sync_policy_) {
        case SyncPolicy::Always:
            // ack-urile asteapta fdatasync-ul; lock-ul ramane prins intentionat. Un fdatasync
            // esuat nu se poate reincerca (Linux poate sa fi aruncat deja paginile murdare):
            // ca Redis, iesim, iar la repornire replay-ul arata exact ce a ajuns pe disc (D1)
            // (_exit nu goleste stdio: stdout redirectat intr-un fisier e bufferizat)
            if (!sync_locked(fd_)) {
                fflush(stdout);
                _exit(1);
            }
            break;
        case SyncPolicy::Everysec:
            // thread-ul dedicat sincronizeaza in afara acestui lock. Un fdatasync
            // lent nu are voie sa intarzie append-ul. Octetii scrisi dupa offsetul
            // capturat raman pending pana la sincronizarea urmatoare.
            if (sync_idle) sync_cv_.notify_one();
            break;
        default:
            break;
    }
    return true;
}

void AOFManager::recover(const std::function<void(const AofRecord&)>& replay) {
    // PER-4: un AOF care exista dar nu poate fi citit opreste pornirea, neatins: altfel
    // serverul ar porni gol, iar prima rescriere ar inlocui istoricul
    const auto refuse = [](const char* what) {
        fprintf(stderr, "AOF: %s: %s; pornirea e refuzata, fisierul ramane neatins\n", what, strerror(errno));
        fflush(stdout);
        _exit(1);
    };
    struct stat sb{};
    if (::stat(kAofPath, &sb) != 0) {
        if (errno != ENOENT) refuse("stat esuat");
        replaying_ = false;
        return;
    }
    const int fd = ::open(kAofPath, O_RDONLY);
    if (fd < 0) refuse("nu pot deschide appendonly.aof");

    // fisierul se pastreaza ca .corrupt abia cand rescrierea a reusit (commit_rewrite)
    auto preserve_as_corrupt = [&](const char* reason) {
        printf("AOF: fisier corupt (%s); starea redata pana aici se rescrie in v3\n", reason);
        corrupt_ = true;
        needs_rewrite_ = true;
    };

    auto truncate_tail = [&](const size_t valid_bytes) {
        const int fd = ::open(kAofPath, O_WRONLY);
        if (fd < 0) {
            fprintf(stderr, "AOF: nu pot trunchia coada incompleta: %s\n", strerror(errno));
            return;
        }
        if (::ftruncate(fd, static_cast<off_t>(valid_bytes)) != 0) {
            fprintf(stderr, "AOF: trunchiere esuata: %s\n", strerror(errno));
        } else {
            fsutil::sync_fd(fd);
            printf("AOF: coada incompleta (crash la scriere) trunchiata la offset %zu\n", valid_bytes);
        }
        ::close(fd);
    };

    Fmt fmt = Fmt::Undetected;
    std::string buf;
    size_t pos = 0;        // offset in buf (pos avanseaza cu fiecare inregistrare)
    size_t compacted = 0;  // octeti deja consumati si dati la o parte din buf
    size_t replayed = 0;

    // citire incrementală: completa bufferul din fisier; la nevoie compacta
    // partea deja consumata ca bufferul sa nu creasca nelimitat
    auto fill = [&]() -> bool {
        if (pos > 0) {
            buf.erase(0, pos);
            compacted += pos;
            pos = 0;
        }
        char chunk[1 << 16];
        ssize_t got;
        while ((got = ::read(fd, chunk, sizeof(chunk))) < 0 && errno == EINTR) {}
        if (got < 0) refuse("citire esuata"); // nu e sfarsitul fisierului: nimic nu se trunchiaza
        if (got == 0) return false;
        buf.append(chunk, static_cast<size_t>(got));
        return true;
    };

    while (true) {
        std::vector<std::string> tokens;
        size_t rec_end = 0;
        resp::Status st;
        while ((st = resp::parse(buf, pos, &rec_end, &tokens)) == resp::Status::NeedMore) {
            if (!fill()) break; // EOF in mijlocul unei inregistrari
        }

        if (st == resp::Status::NeedMore) {
            if (pos < buf.size()) truncate_tail(compacted + pos);
            break; // istoricul complet ramane neatins
        }
        if (st == resp::Status::Malformed) {
            preserve_as_corrupt("inregistrare malformata");
            break;
        }

        const size_t rec_len = rec_end - pos;
        pos = rec_end;

        if (fmt == Fmt::Undetected) {
            if (tokens.size() == 2 && tokens[0] == kMagicToken) {
                uint64_t ver = 0;
                if (!fsutil::parse_u64(tokens[1], &ver)) {
                    preserve_as_corrupt("header ilegibil");
                    break;
                }
                if (ver != kAofVersion) {
                    preserve_as_corrupt("versiune viitoare, nesuportata");
                    break;
                }
                fmt = Fmt::V3;
                continue; // headerul se consuma, nu se redate
            }
            // fara header: formatele vechi. Distinctia v1/v2 se stabileste o
            // singura data, pe prima inregistrare (nu per comanda, ca inainte):
            // in v2, comanda e al doilea token; in v1, primul.
            if (tokens.size() >= 2 && is_write_cmd(tokens[1])) fmt = Fmt::V2;
            else fmt = Fmt::V1;
            needs_rewrite_ = true;
        }

        AofRecord rec;
        if (!build_record(fmt, tokens, &rec)) {
            preserve_as_corrupt("meta invalida sau lipsa");
            break;
        }
        replay(rec);
        replayed++;
    }

    ::close(fd);
    printf("AOF Recovery: %zu inregistrari redate (format: %s)\n", replayed,
           fmt == Fmt::V3 ? "v3" : fmt == Fmt::V2 ? "v2" : fmt == Fmt::V1 ? "v1" : "necunoscut");
    replaying_ = false;
}

bool AOFManager::start_rewrite() {
    std::lock_guard lock(mutex_);
    if (rewrite_fd_ >= 0) return true;
    base_size_ = size_.load(); // orice incercare reseteaza baza (vezi rewrite_due)
    torn_retry_at_ = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    publish_sizes();
    rewrite_fd_ = ::open("appendonly.aof.tmp", O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW, 0600);
    if (rewrite_fd_ < 0) {
        fprintf(stderr, "AOF: rescriere: nu pot crea fisierul temporar: %s\n", strerror(errno));
        return false;
    }
    if (!fsutil::write_all(rewrite_fd_, kAofHeader, sizeof(kAofHeader) - 1)) {
        fprintf(stderr, "AOF: rescriere: headerul nu a putut fi scris\n");
        ::close(rewrite_fd_);
        rewrite_fd_ = -1;
        ::unlink("appendonly.aof.tmp");
        return false;
    }
    return true;
}

bool AOFManager::append_rewrite(const AofRecord& rec) {
    std::lock_guard lock(mutex_);
    if (rewrite_fd_ < 0) return false;
    const std::string data = encode_record(rec);
    if (!fsutil::write_all(rewrite_fd_, data.data(), data.size())) {
        fprintf(stderr, "AOF: rescriere: scriere esuata: %s\n", strerror(errno));
        return false;
    }
    return true;
}

void AOFManager::abort_locked() {
    last_tail_ = 0;
    if (rewrite_fd_ >= 0) {
        ::close(rewrite_fd_);
        rewrite_fd_ = -1;
    }
    ::unlink("appendonly.aof.tmp");
    // fisierul original (vechi) ramane neatins: rescrierea poate fi reincercata
}

void AOFManager::abort_rewrite() {
    std::lock_guard lock(mutex_);
    abort_locked();
}

bool AOFManager::append_tail(const uint64_t from) {
    std::lock_guard lock(mutex_);
    if (rewrite_fd_ < 0) return false;
    const int in = ::open(kAofPath, O_RDONLY);
    if (in < 0) return false;

    std::string buf(1 << 16, '\0');
    const uint64_t end = size_.load(std::memory_order_relaxed);
    last_tail_ = end >= from ? end - from : 0;
    bool ok = true;
    for (uint64_t off = from; ok && off < end;) {
        const size_t n = static_cast<size_t>(std::min<uint64_t>(buf.size(), end - off));
        ok = fsutil::pread_all(in, buf.data(), n, static_cast<off_t>(off)) && fsutil::write_all(rewrite_fd_, buf.data(), n);
        off += n;
    }
    ::close(in);
    if (!ok) fprintf(stderr, "AOF: rescriere: coada nu a putut fi copiata: %s\n", strerror(errno));
    return ok;
}

bool AOFManager::commit_rewrite() {
    std::lock_guard lock(mutex_);
    if (rewrite_fd_ < 0) return false;

    struct stat sb{};
    const uint64_t written = ::fstat(rewrite_fd_, &sb) == 0 ? static_cast<uint64_t>(sb.st_size) : 0;
    if (!fsutil::sync_fd(rewrite_fd_)) {
        fprintf(stderr, "AOF: rescriere: fdatasync esuat: %s\n", strerror(errno));
        abort_locked();
        return false;
    }
    if (::close(rewrite_fd_) != 0) {
        healthy_ = false;
        fprintf(stderr, "AOF: rescriere: close esuat: %s\n", strerror(errno));
        rewrite_fd_ = -1;
        ::unlink("appendonly.aof.tmp");
        return false;
    }
    rewrite_fd_ = -1;

    // fisierul corupt ramane pentru diagnostic: un link, ca un crash inainte de rename
    // sa lase AOF-ul in loc (pornirea urmatoare reface rescrierea)
    if (corrupt_) {
        const std::string dst = std::string(kAofPath) + ".corrupt." + std::to_string(now_ms());
        if (::link(kAofPath, dst.c_str()) != 0) {
            fprintf(stderr, "AOF: rescriere: nu pot pastra fisierul corupt: %s\n", strerror(errno));
            ::unlink("appendonly.aof.tmp");
            return false;
        }
        printf("AOF: fisierul corupt pastrat pentru diagnostic: %s\n", dst.c_str());
        corrupt_ = false;
    }

    // substitutie atomica: ori vechiul fisier, ori cel nou v3, niciodata unul partial
    if (::rename("appendonly.aof.tmp", kAofPath) != 0) {
        healthy_ = false;
        fprintf(stderr, "AOF: rescriere: rename esuat: %s\n", strerror(errno));
        ::unlink("appendonly.aof.tmp");
        return false;
    }
    fsutil::sync_dir();

    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
    fd_ = ::open(kAofPath, O_WRONLY | O_CREAT | O_APPEND, 0600);
    // generatie noua: o sincronizare in zbor pe fd-ul vechi nu marcheaza fisierul nou
    bump_generation_locked();
    healthy_ = fd_ >= 0;
    torn_ = false; // fisier nou: coada copiata se opreste la size_, inaintea octetilor rupti
    needs_rewrite_ = false;
    size_ = written;
    // baza e instantaneul, nu fisierul cu coada: daca scrierile din timpul
    // copilului au umflat rezultatul, urmatoarea comanda mai rescrie o data
    const uint64_t snapshot = written >= last_tail_ ? written - last_tail_ : written;
    base_size_ = snapshot == 0 ? 1 : snapshot;
    last_tail_ = 0;
    // rewrite_fd_ a fost deja fdatasync-uit inainte de rename; acel inode e durabil
    synced_ = healthy_ ? written : 0;
    last_sync_epoch_ms_ = healthy_ ? now_ms() : last_sync_epoch_ms_;
    publish_sync_locked();
    publish_sizes();
    sync_cv_.notify_all();
    printf("AOF: rescriere finalizata (%llu octeti)\n", static_cast<unsigned long long>(written));
    return healthy_;
}
