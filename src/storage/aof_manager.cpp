#include "aof_manager.h"
#include "aof_files.h"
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
    constexpr char kRewritePath[] = "appendonly.aof.tmp";
    constexpr char kMagicToken[] = "SOMNIUM-AOF";
    constexpr char kMetaToken[] = "SOMNIUM-META";
    constexpr size_t kFlushBytes = 1 << 16; // peste atat, append() scrie singur

    // comenzi de scriere: doar ele apar in AOF (in ambele formate vechi)
    bool is_write_cmd(const std::string& c) {
        return c == "SET" || c == "DEL" || c == "CRDTMERGE";
    }

    // v4: clock e versiunea HLC de la creare, ca versiunile noi sa ramana peste istoricul sters
    std::string encode_header(const uint64_t clock) {
        const std::string c = std::to_string(clock);
        return "*3\r\n$11\r\nSOMNIUM-AOF\r\n$1\r\n4\r\n$" + std::to_string(c.size()) + "\r\n" + c + "\r\n";
    }

    // Tagged: v3 si v4, aceleasi inregistrari
    enum class Fmt { Undetected, Tagged, V2, V1 };

    // din tokens in structura de mutatie, in functie de format
    bool build_record(const Fmt fmt, const std::vector<std::string>& tokens, AofRecord* rec) {
        if (fmt == Fmt::Tagged) {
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
    : peers_need(cfg.peers.empty() ? UINT64_MAX : 0),
      sync_policy_(cfg.aof_sync),
      sync_interval_ms_(cfg.aof_sync_interval_ms),
      sync_delay_ms_(cfg.aof_sync_delay_ms),
      rewrite_min_(cfg.aof_rewrite_min_bytes),
      backlog_(cfg.repl_backlog_bytes) {
    next_attempt_ = std::chrono::steady_clock::now() + std::chrono::milliseconds(sync_interval_ms_);
    if (sync_policy_ == SyncPolicy::Everysec) {
        sync_thread_ = std::thread([this] { sync_worker(); });
    }
}

void AOFManager::publish_sizes() const {
    global_metrics.aof_bytes.store(total_bytes(), std::memory_order_relaxed);
    global_metrics.aof_base_bytes.store(base_size_, std::memory_order_relaxed);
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
        ::unlink(kRewritePath);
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
    fprintf(stderr, "AOF: %s: %s\n", what, strerror(errno));
}

// Creeaza segmentul urmator si trece pe el. Cel vechi devine definitiv: intreg si pe disc
// inainte sa existe urmatorul, altfel dupa o pana de curent ar lipsi inregistrari din
// mijlocul istoriei. Un esec lasa segmentul vechi in uz.
bool AOFManager::next_segment_locked(const uint64_t clock) {
    if (opened_ && fd_ < 0 && !open_locked()) return false; // taie si o inregistrare rupta
    const int old = ::open(AofFile{segment_}.path().c_str(), O_RDONLY);
    // doar la pornire, fara niciun jurnal, nu exista nimic inaintea segmentului nou
    const bool durable = old >= 0 ? fsutil::sync_fd(old) : errno == ENOENT && !opened_;
    if (!durable) report_locked("segmentul vechi nu poate fi sincronizat");
    if (old >= 0) ::close(old);
    if (!durable) return false;

    // O_TRUNC: numarul e peste toate cele existente, deci doar o creare esuata l-a putut lasa
    const std::string path = AofFile{segment_ + 1}.path();
    const std::string header = encode_header(clock);
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_APPEND | O_NOFOLLOW, 0600);
    if (fd < 0 || !fsutil::write_all(fd, header.data(), header.size()) || !fsutil::sync_fd(fd)) {
        report_locked("nu pot crea segmentul urmator");
        if (fd >= 0) {
            ::close(fd);
            ::unlink(path.c_str());
        }
        return false;
    }
    fsutil::sync_dir();

    if (fd_ >= 0) ::close(fd_);
    fd_ = fd;
    ++segment_;
    opened_ = true;
    closed_bytes_ += size_;
    size_ = header.size();
    synced_ = header.size();
    last_sync_epoch_ms_ = now_ms();
    // o sincronizare in zbor pe segmentul vechi nu il marcheaza pe cel nou
    bump_generation_locked();
    publish_sizes();
    publish_sync_locked();
    return true;
}

// Prima deschidere creeaza un segment nou; dupa o scriere esuata, il redeschide pe cel
// curent si taie ce a ajuns partial in el (replay-ul s-ar opri acolo).
bool AOFManager::open_locked() {
    if (!opened_) return next_segment_locked(clock_);
    // fara O_CREAT: un segment disparut nu se inlocuieste pe tacute cu unul gol
    fd_ = ::open(AofFile{segment_}.path().c_str(), O_WRONLY | O_APPEND);
    struct stat sb{};
    if (fd_ < 0 || ::fstat(fd_, &sb) != 0 ||
        (static_cast<uint64_t>(sb.st_size) > size_ && ::ftruncate(fd_, static_cast<off_t>(size_.load())) != 0)) {
        report_locked("nu pot redeschide segmentul curent");
        if (fd_ >= 0) ::close(fd_);
        fd_ = -1;
        return false;
    }
    size_ = std::min(size_.load(), static_cast<uint64_t>(sb.st_size));
    synced_ = 0; // ce a scris fd-ul vechi poate sa nu fi ajuns pe disc
    bump_generation_locked();
    return true;
}

bool AOFManager::open_file(const uint64_t clock) {
    std::lock_guard lock(mutex_);
    if (fd_ >= 0) return true;
    clock_ = clock;
    if (!open_locked()) {
        healthy_ = false;
        return false;
    }
    if (sync_policy_ == SyncPolicy::Everysec) {
        printf("AOF: format v4, politica durabilitate: everysec (thread dedicat, interval %lld ms)\n",
               sync_interval_ms_);
    } else {
        printf("AOF: format v4, politica durabilitate: %s\n", policy_name());
    }
    return true;
}

bool AOFManager::append(const std::string& room_name, const std::vector<std::string>& args,
                        const long long expire_at, const uint64_t timestamp_ms, const uint32_t node_id) {
    // pending_ si replaying_ sunt doar ale thread-ului de comenzi: fara mutex pana la flush
    if (replaying_) return false;
    encode(pending_, room_name, args, expire_at, timestamp_ms, node_id);
    // un pipeline de mutatii mari nu aduna in RAM mai mult de atat
    return pending_.size() < kFlushBytes || flush();
}

bool AOFManager::flush() {
    retried_ = false;
    // fara fisier deschis, si un lot gol incearca deschiderea: writable() se bazeaza pe ea
    if (pending_.empty() && fd_ >= 0) return true;
    const auto wait_t0 = std::chrono::steady_clock::now();
    std::lock_guard lock(mutex_);
    note_append_wait(wait_t0);

    // thread-ul de sync doarme fara termen doar cat nu are nimic de sincronizat: numai
    // atunci are nevoie de semnal (altfel fiecare flush l-ar trezi degeaba)
    const bool sync_idle = fd_ < 0 || size_.load(std::memory_order_relaxed) <= synced_;

    if (fd_ < 0) {
        if (!open_locked()) {
            healthy_ = false;
            return false;
        }
        healthy_ = true;
    }

    const size_t bytes = pending_.size();
    if (!fsutil::write_all(fd_, pending_.data(), bytes)) {
        // o scriere partiala (ENOSPC, EFBIG) lasa o inregistrare rupta dupa size_: redeschiderea
        // o taie inainte de orice scriere, iar la un crash recovery-ul o vede drept coada
        healthy_ = false;
        report_locked("scriere esuata");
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

uint64_t AOFManager::recover(const std::function<void(const AofRecord&, LogPosition)>& replay,
                             const uint64_t covered_segment) {
    // PER-4: un jurnal care exista dar nu poate fi citit opreste pornirea, neatins: altfel
    // serverul ar porni gol, iar prima rescriere ar inlocui istoricul
    const auto refuse = [](const std::string& what) {
        fprintf(stderr, "AOF: %s; pornirea e refuzata, fisierele raman neatinse\n", what.c_str());
        fflush(stdout);
        _exit(1);
    };
    std::vector<AofFile> files, stale;
    if (std::string error; !list_aof(&files, &stale, &error)) refuse(error);
    if (files.empty() && covered_segment > 0) {
        segment_ = covered_segment;
        needs_rewrite_ = true; // baza de la care porneste sirul nou
    } else if (!files.empty() && files.back().number < covered_segment) {
        refuse("jurnalul se opreste inaintea segmentului " + std::to_string(covered_segment) + ", numit de un snapshot");
    }

    uint64_t clock = 0;
    size_t replayed = 0;

    // false = corupt: nimic de dupa nu se mai redate
    const auto replay_file = [&](const AofFile& file, const bool newest) {
        const std::string path = file.path();
        const auto fail = [&](const char* what) { refuse(path + ": " + what + ": " + strerror(errno)); };
        const auto corrupt = [&](const char* reason) {
            printf("AOF: %s corupt (%s); starea redata pana aici se rescrie\n", path.c_str(), reason);
            return false;
        };
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) fail("nu poate fi deschis");

        Fmt fmt = Fmt::Undetected;
        std::string buf;
        size_t pos = 0;        // offset in buf (pos avanseaza cu fiecare inregistrare)
        size_t compacted = 0;  // octeti deja consumati si dati la o parte din buf

        // citire incrementală: completa bufferul din fisier; la nevoie compacta
        // partea deja consumata ca bufferul sa nu creasca nelimitat
        const auto fill = [&]() -> bool {
            if (pos > 0) {
                buf.erase(0, pos);
                compacted += pos;
                pos = 0;
            }
            char chunk[1 << 16];
            ssize_t got;
            while ((got = ::read(fd, chunk, sizeof(chunk))) < 0 && errno == EINTR) {}
            if (got < 0) fail("citire esuata"); // nu e sfarsitul fisierului: nimic nu se trunchiaza
            if (got == 0) return false;
            buf.append(chunk, static_cast<size_t>(got));
            return true;
        };

        const auto replay_records = [&] {
            while (true) {
                std::vector<std::string> tokens;
                size_t rec_end = 0;
                resp::Status st;
                while ((st = resp::parse(buf, pos, &rec_end, &tokens)) == resp::Status::NeedMore) {
                    if (!fill()) break; // EOF, poate in mijlocul unei inregistrari
                }
                if (st == resp::Status::Malformed) return corrupt("inregistrare malformata");
                if (st == resp::Status::NeedMore) {
                    if (pos == buf.size()) {
                        // un segment gol: headerul lui era coada incompleta, taiata la o pornire
                        return !file.base || fmt != Fmt::Undetected || corrupt("baza fara header");
                    }
                    // doar ultimul segment era in scriere la crash: in rest, coada rupta e coruptie
                    if (!newest) return corrupt("coada incompleta intr-un fisier inchis");
                    if (::truncate(path.c_str(), static_cast<off_t>(compacted + pos)) != 0) {
                        fail("coada incompleta nu poate fi trunchiata");
                    }
                    printf("AOF: coada incompleta (crash la scriere) trunchiata la offset %zu\n", compacted + pos);
                    return true;
                }
                pos = rec_end;
                if (tokens.empty()) return corrupt("inregistrare goala");

                if (fmt == Fmt::Undetected) {
                    if (tokens[0] == kMagicToken && (tokens.size() == 2 || !is_write_cmd(tokens[1]))) {
                        uint64_t created = 0;
                        const bool v3 = tokens.size() == 2 && tokens[1] == "3";
                        const bool v4 = tokens.size() == 3 && tokens[1] == "4" && fsutil::parse_u64(tokens[2], &created);
                        if (!v3 && !v4) return corrupt("header sau versiune necunoscuta");
                        clock = std::max(clock, created);
                        fmt = Fmt::Tagged;
                        continue; // headerul se consuma, nu se redate
                    }
                    if (file.number != 0 || file.base) return corrupt("header lipsa");
                    // fara header: formatele vechi. Distinctia v1/v2 se stabileste o
                    // singura data, pe prima inregistrare (nu per comanda, ca inainte):
                    // in v2, comanda e al doilea token; in v1, primul.
                    fmt = tokens.size() >= 2 && is_write_cmd(tokens[1]) ? Fmt::V2 : Fmt::V1;
                    printf("AOF: %s are formatul vechi %s; se rescrie\n", path.c_str(), fmt == Fmt::V2 ? "v2" : "v1");
                    needs_rewrite_ = true;
                }

                AofRecord rec;
                if (!build_record(fmt, tokens, &rec)) return corrupt("meta invalida sau lipsa");
                replay(rec, file.base ? kInBase : LogPosition{file.number, compacted + pos});
                replayed++;
            }
        };
        const bool ok = replay_records();
        ::close(fd);
        closed_bytes_ += compacted + pos;
        return ok;
    };

    for (size_t i = 0; i < files.size(); ++i) {
        if (replay_file(files[i], i + 1 == files.size())) continue;
        // si fisierele de dupa el raman neredate, deci se pastreaza impreuna (commit_rewrite)
        for (size_t j = i; j < files.size(); ++j) corrupt_.push_back(files[j].path());
        needs_rewrite_ = true;
        break;
    }
    if (!files.empty()) {
        segment_ = files.back().number;
        printf("AOF Recovery: %zu inregistrari redate din %zu fisier(e)\n", replayed, files.size());
    }
    // ca Redis: dimensiunea de la pornire e baza pentru rescrierea automata
    base_size_ = closed_bytes_;
    // un crash intre redenumirea bazei si stergerea segmentelor pe care le inlocuieste
    if (!needs_rewrite_) drop_replaced(stale);
    replaying_ = false;
    return clock;
}

// De la cel mai vechi: un peer deduce din lipsa segmentului urmator ca a ajuns la capat, deci
// sirul pastrat nu are voie sa aiba goluri.
void AOFManager::drop_replaced(const std::vector<AofFile>& stale) {
    // un jurnal corupt sau in format vechi nu se poate trimite: peer-ii reiau de la baza noua
    const uint64_t need = needs_rewrite_ ? UINT64_MAX : peers_need.load();
    const auto wanted = [&](const AofFile& f) { return !f.base && f.number >= need; };
    std::error_code ec;
    const auto size = [&](const AofFile& f) {
        const auto n = std::filesystem::file_size(f.path(), ec);
        return ec ? 0 : static_cast<uint64_t>(n);
    };
    uint64_t kept = 0;
    for (const AofFile& f : stale) kept += wanted(f) ? size(f) : 0;
    size_t dropped = 0;
    oldest_kept_ = UINT64_MAX;
    for (const AofFile& f : stale) {
        if (wanted(f)) {
            if (kept <= backlog_) {
                oldest_kept_ = std::min(oldest_kept_, f.number);
                continue;
            }
            kept -= size(f);
            ++dropped;
        }
        ::unlink(f.path().c_str());
    }
    if (dropped > 0) {
        printf("AOF: %zu segment(e) asteptate de un peer sterse (SOMNIUM_REPL_BACKLOG_BYTES)\n", dropped);
    }
}

void AOFManager::release_segments() {
    if (oldest_kept_ >= peers_need.load(std::memory_order_relaxed)) return;
    oldest_kept_ = UINT64_MAX; // o eroare de citire a directorului nu se reia la fiecare comanda
    std::vector<AofFile> live, stale;
    std::string error;
    if (list_aof(&live, &stale, &error)) drop_replaced(stale);
}

bool AOFManager::start_rewrite(const uint64_t clock) {
    // un lot care nu se poate scrie acum pleaca in segmentul nou, tot in ordine
    if (!pending_.empty()) flush();
    std::lock_guard lock(mutex_);
    base_size_ = total_bytes(); // orice incercare reseteaza baza (vezi rewrite_due)
    publish_sizes();
    // fisier nou, nu O_TRUNC: copilul unui server ucis mai poate scrie in cel vechi
    ::unlink(kRewritePath);
    rewrite_fd_ = ::open(kRewritePath, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (rewrite_fd_ < 0) {
        fprintf(stderr, "AOF: rescriere: nu pot crea fisierul temporar: %s\n", strerror(errno));
        return false;
    }
    const std::string header = encode_header(clock);
    if (!fsutil::write_all(rewrite_fd_, header.data(), header.size())) {
        fprintf(stderr, "AOF: rescriere: headerul nu a putut fi scris\n");
        abort_locked();
        return false;
    }
    // tot ce urmeaza dupa instantaneu ajunge in segmentul nou
    if (!next_segment_locked(clock)) {
        abort_locked();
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
    if (rewrite_fd_ >= 0) {
        ::close(rewrite_fd_);
        rewrite_fd_ = -1;
    }
    ::unlink(kRewritePath);
    // segmentele raman toate in uz: rescrierea poate fi reincercata
}

void AOFManager::abort_rewrite() {
    std::lock_guard lock(mutex_);
    abort_locked();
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
        ::unlink(kRewritePath);
        return false;
    }
    rewrite_fd_ = -1;

    // fisierele corupte raman pentru diagnostic: linkuri, ca un crash inainte de rename
    // sa lase jurnalul in loc (pornirea urmatoare reface rescrierea)
    for (const std::string& path : corrupt_) {
        const std::string dst = path + ".corrupt." + std::to_string(now_ms());
        if (::link(path.c_str(), dst.c_str()) != 0) {
            fprintf(stderr, "AOF: rescriere: nu pot pastra fisierul corupt: %s\n", strerror(errno));
            ::unlink(kRewritePath);
            return false;
        }
        printf("AOF: fisierul corupt pastrat pentru diagnostic: %s\n", dst.c_str());
    }

    // de aici recovery-ul porneste de la baza si ignora tot ce inlocuieste ea, deci un
    // crash inainte de stergeri nu pierde si nu invie nimic
    if (::rename(kRewritePath, AofFile{segment_ - 1, true}.path().c_str()) != 0) {
        healthy_ = false;
        fprintf(stderr, "AOF: rescriere: rename esuat: %s\n", strerror(errno));
        ::unlink(kRewritePath);
        return false;
    }
    fsutil::sync_dir();
    std::vector<AofFile> live, stale;
    std::string error;
    list_aof(&live, &stale, &error); // ce ramane nesters acum sterge pornirea urmatoare
    drop_replaced(stale);

    corrupt_.clear();
    needs_rewrite_ = false;
    closed_bytes_ = written;
    base_size_ = written;
    publish_sizes();
    printf("AOF: rescriere finalizata (%llu octeti)\n", static_cast<unsigned long long>(written));
    return true;
}
