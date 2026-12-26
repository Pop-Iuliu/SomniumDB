#include "snapshot_manager.h"
#include "fs_util.h"
#include "../core/hlc.h"
#include "../io/event_loop.h"
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <thread>
#include <unordered_map>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace {
    constexpr std::string_view SNAPSHOT_MAGIC = "RSNP";
    constexpr uint32_t SNAPSHOT_VERSION = 3;
    constexpr size_t HEADER_BYTES = 4 + 4 + 7 * 8; // urmat de suma lui

    std::string snapshot_path(const std::string& room_name) { return "room_" + room_name + ".bin"; }

    void destroy_all_records(std::unordered_map<std::string, Record*>& keys, PoolAllocator<Record, 1024>& pool) {
        for (const auto& [key, rec] : keys) pool.destroy(rec);
        keys.clear();
    }

    // citire cu verificarea capatului: dupa prima lipsa, ok ramane false si totul e zero
    struct Reader {
        std::string_view data;
        bool ok = true;

        // compararea cu ce a ramas, nu "off + n": o lungime absurda (0xFF..) ar trece peste SIZE_MAX
        std::string_view bytes(const uint64_t n) {
            if (!ok || n > data.size()) {
                ok = false;
                return {};
            }
            const std::string_view out = data.substr(0, n);
            data.remove_prefix(n);
            return out;
        }
        template <typename T>
        T number() {
            T v{};
            if (const std::string_view raw = bytes(sizeof(T)); ok) std::memcpy(&v, raw.data(), sizeof(T));
            return v;
        }
        std::string text() { return std::string(bytes(number<uint64_t>())); }
        LogPosition position() {
            const auto segment = number<uint64_t>();
            return {segment, number<uint64_t>()};
        }
    };
} // namespace

uint64_t SnapshotManager::checksum(const std::string_view data, uint64_t h) {
    for (const unsigned char c : data) h = (h ^ c) * 0x100000001b3ull;
    return h;
}

bool SnapshotManager::has_snapshot(const std::string& room_name) {
    struct stat sb{};
    return ::stat(snapshot_path(room_name).c_str(), &sb) == 0 && S_ISREG(sb.st_mode);
}

std::vector<std::pair<std::string, LogPosition>> SnapshotManager::list() {
    constexpr std::string_view prefix = "room_", suffix = ".bin";
    std::vector<std::pair<std::string, LogPosition>> out;
    std::error_code ec;
    for (std::filesystem::directory_iterator it(".", ec), end; !ec && it != end; it.increment(ec)) {
        const std::string file = it->path().filename().string();
        if (!file.starts_with(prefix) || !file.ends_with(suffix) || file.size() <= prefix.size() + suffix.size()) continue;
        const std::string name = file.substr(prefix.size(), file.size() - prefix.size() - suffix.size());
        if (!has_snapshot(name)) continue;

        char raw[HEADER_BYTES + 8];
        LogPosition covered;
        if (const int fd = ::open(file.c_str(), O_RDONLY | O_CLOEXEC); fd >= 0) {
            if (fsutil::pread_all(fd, raw, sizeof(raw), 0)) {
                Reader in{{raw, sizeof(raw)}};
                uint64_t sum = 0;
                std::memcpy(&sum, raw + HEADER_BYTES, sizeof(sum));
                if (in.bytes(4) == SNAPSHOT_MAGIC && in.number<uint32_t>() == SNAPSHOT_VERSION &&
                    sum == checksum({raw, HEADER_BYTES})) {
                    covered = in.position();
                }
            }
            ::close(fd);
        }
        out.emplace_back(name, covered);
    }
    return out;
}

SnapshotManager::Wake SnapshotManager::wakeup_room(Room& room, PoolAllocator<Record, 1024>& pool, uint64_t* watermark) {
    const std::string filename = snapshot_path(room.name);
    const Wake absent = room.logged == LogPosition{} ? Wake::Missing : Wake::Unreadable;
    struct stat sb{};
    // doar fisiere regulate conteaza; un director cu acelasi nume nu e un
    // snapshot (si poate servi drept injectie de esec la rename)
    if (::stat(filename.c_str(), &sb) != 0) return errno == ENOENT ? absent : Wake::Unreadable;
    if (!S_ISREG(sb.st_mode)) return absent;

    std::string data(static_cast<size_t>(sb.st_size), '\0');
    const int fd = ::open(filename.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return Wake::Unreadable;
    const bool read_ok = fsutil::pread_all(fd, data.data(), data.size(), 0);
    ::close(fd);
    return read_ok && parse(data, room, pool, watermark) ? Wake::Loaded : Wake::Unreadable;
}

bool SnapshotManager::parse(const std::string_view data, Room& room, PoolAllocator<Record, 1024>& pool,
                            uint64_t* watermark) {
    Reader in{data};
    uint32_t version = 1; // fara magic: primii 8 octeti sunt numarul de inregistrari
    if (data.starts_with(SNAPSHOT_MAGIC)) {
        in.bytes(SNAPSHOT_MAGIC.size());
        version = in.number<uint32_t>();
        if (!in.ok || (version != 2 && version != SNAPSHOT_VERSION)) return false;
    }

    LogPosition covered;
    ColdFile cold;
    uint64_t saved_watermark = 0, num_cold = 0, num_tombs = 0;
    if (version == SNAPSHOT_VERSION) {
        if (in.data.size() < sizeof(uint64_t)) return false;
        uint64_t sum = 0;
        std::memcpy(&sum, data.data() + data.size() - sizeof(sum), sizeof(sum));
        if (sum != checksum(data.substr(0, data.size() - sizeof(sum)))) return false;
        in.data.remove_suffix(sizeof(sum));
        covered = in.position();
        saved_watermark = in.number<uint64_t>();
        cold.generation = cold.saved_generation = in.number<uint64_t>();
    }
    const auto num_records = in.number<uint64_t>();
    if (version == SNAPSHOT_VERSION) {
        num_cold = in.number<uint64_t>();
        num_tombs = in.number<uint64_t>();
        in.number<uint64_t>(); // suma headerului, inclusa in cea verificata mai sus
    }

    // stare temporara: camera e atinsa doar dupa o incarcare completa. Un contor absurd se
    // opreste la capatul datelor
    std::unordered_map<std::string, Record*> loaded;
    for (uint64_t i = 0; in.ok && i < num_records; ++i) {
        std::string key = in.text();
        std::string value = in.text();
        const auto expire_at = in.number<long long>();
        const auto ts = version == 1 ? 0 : in.number<uint64_t>();
        const auto node = version == 1 ? 1 : in.number<uint32_t>();
        if (!in.ok) break;
        const auto [it, inserted] = loaded.try_emplace(std::move(key), nullptr);
        if (!inserted) pool.destroy(it->second); // ultima aparitie a cheii castiga
        it->second = pool.construct(std::move(value), expire_at);
        it->second->timestamp_ms = hlc::normalize(ts); // snapshot-urile vechi tin ms
        it->second->node_id = node;
    }
    uint64_t live = 0;
    for (uint64_t i = 0; in.ok && i < num_cold; ++i) {
        std::string key = in.text();
        const auto off = in.number<uint64_t>();
        const auto len = in.number<uint64_t>();
        // o inregistrare are cel putin headerul ei
        if (!in.ok || len < ColdFile::kHeader || off > INT64_MAX || len > INT64_MAX - off) {
            in.ok = false;
            break;
        }
        // o cheie e fie in RAM, fie in index
        if (const auto it = loaded.find(key); it != loaded.end()) {
            pool.destroy(it->second);
            loaded.erase(it);
        }
        const auto [it, inserted] = cold.index.try_emplace(std::move(key));
        if (!inserted) live -= it->second.len;
        it->second = {off, len};
        live += len;
        // capatul fisierului logic: ce a fost scris dupa snapshot se suprascrie
        cold.file_bytes = std::max(cold.file_bytes, off + len);
    }
    if (live > cold.file_bytes) in.ok = false; // inregistrari suprapuse
    cold.obsolete_bytes = cold.file_bytes - live;
    std::unordered_map<std::string, Version> tombstones;
    for (uint64_t i = 0; in.ok && i < num_tombs; ++i) {
        std::string key = in.text();
        const auto ts = in.number<uint64_t>();
        const auto node = in.number<uint32_t>();
        if (in.ok) tombstones.insert_or_assign(std::move(key), Version{ts, node});
    }

    // v2 accepta octeti in plus dupa ultima inregistrare, ca pana acum
    if (!in.ok || (version == SNAPSHOT_VERSION && !in.data.empty())) {
        destroy_all_records(loaded, pool);
        return false;
    }
    destroy_all_records(room.keys, pool);
    room.keys = std::move(loaded);
    room.cold = std::move(cold);
    room.tombstones = std::move(tombstones);
    room.logged = covered;
    *watermark = saved_watermark;
    return true;
}

namespace {
    // Fisierul temporar al unui snapshot: scriere cu suma de control din mers, apoi
    // fdatasync + close + rename. Dupa prima eroare nu mai scrie nimic, iar commit() e false.
    // Pe loc sau, cu un EventLoop, prin ring.
    class SnapshotFile {
    public:
        explicit SnapshotFile(const std::string& room_name)
            : name(room_name), path(snapshot_path(room_name)), tmp(path + ".tmp") {
            fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | O_CLOEXEC, 0600);
            if (fd < 0) fail("nu pot crea fisierul temporar");
        }

        void write(const std::string_view data) {
            if (!ok) return;
            sum = SnapshotManager::checksum(data, sum);
            if (!fsutil::write_all(fd, data.data(), data.size())) fail("scriere esuata");
        }

        io::Task<bool> write(io::EventLoop& loop, std::string_view data) {
            sum = SnapshotManager::checksum(data, sum);
            const bool complete = co_await put(loop, data);
            co_return complete;
        }

        bool commit() {
            const uint64_t total = sum;
            write({reinterpret_cast<const char*>(&total), sizeof(total)});
            if (ok && !fsutil::sync_fd(fd)) fail("fdatasync a esuat");
            if (!publish()) return false;
            fsutil::sync_dir();
            return true;
        }

        // `rest`: ce a ramas de scris; pleaca intr-o singura scriere cu suma
        io::Task<bool> commit(io::EventLoop& loop, std::string rest) {
            sum = SnapshotManager::checksum(rest, sum);
            rest.append(reinterpret_cast<const char*>(&sum), sizeof(sum));
            const bool complete = co_await put(loop, rest);
            if (complete) {
                const int synced = co_await loop.fdatasync(fd);
                if (synced < 0) fail("fdatasync a esuat", -synced);
            }
            if (!publish()) co_return false;
            if (const int dir = ::open(".", O_RDONLY | O_DIRECTORY | O_CLOEXEC); dir >= 0) { // ca sync_dir()
                co_await loop.fsync(dir);
                ::close(dir);
            }
            co_return true;
        }

    private:
        std::string name, path, tmp;
        int fd = -1;
        uint64_t sum = SnapshotManager::checksum({});
        uint64_t written = 0; // doar prin ring
        bool ok = true;

        io::Task<bool> put(io::EventLoop& loop, std::string_view data) {
            while (ok && !data.empty()) {
                const int n = co_await loop.write(fd, data, written);
                if (n > 0) {
                    data.remove_prefix(static_cast<size_t>(n));
                    written += static_cast<uint64_t>(n);
                } else if (n != -EINTR) {
                    fail("scriere esuata", n < 0 ? -n : EIO);
                }
            }
            co_return ok;
        }

        bool publish() {
            if (fd >= 0 && ::close(fd) != 0 && ok) fail("close esuat");
            // rename atomic, dar VALIDAT: daca esueaza, inregistrarile raman in RAM
            if (ok && ::rename(tmp.c_str(), path.c_str()) != 0) fail("rename esuat");
            if (!ok && fd >= 0) ::unlink(tmp.c_str());
            return ok;
        }

        void fail(const char* what, const int error = errno) {
            fprintf(stderr, "Snapshot '%s': %s: %s\n", name.c_str(), what, strerror(error));
            ok = false;
        }
    };

    void number(std::string& out, const auto v) { out.append(reinterpret_cast<const char*>(&v), sizeof(v)); }
    void text(std::string& out, const std::string& v) {
        number(out, static_cast<uint64_t>(v.size()));
        out += v;
    }

    std::string header(const LogPosition at, const uint64_t watermark, const uint64_t generation, const uint64_t keys,
                       const uint64_t cold, const uint64_t tombstones) {
        std::string out(SNAPSHOT_MAGIC);
        number(out, SNAPSHOT_VERSION);
        for (const uint64_t v : {at.segment, at.offset, watermark, generation, keys, cold, tombstones}) number(out, v);
        number(out, SnapshotManager::checksum(out));
        return out;
    }

    // cate o inregistrare din fiecare lista a formatului v3
    void entry(std::string& out, const std::string& key, const Record& r) {
        text(out, key);
        text(out, r.value);
        number(out, r.expire_at);
        number(out, r.timestamp_ms);
        number(out, r.node_id);
    }
    void entry(std::string& out, const std::string& key, const Record* r) { entry(out, key, *r); }
    void entry(std::string& out, const std::string& key, const ColdFile::Ref& ref) {
        text(out, key);
        number(out, ref.off);
        number(out, ref.len);
    }
    void entry(std::string& out, const std::string& key, const Version& v) {
        text(out, key);
        number(out, v.ts);
        number(out, v.node);
    }
} // namespace

void SnapshotImage::Section::add(const std::string& key, const auto& value) {
    constexpr size_t kChunk = 1 << 20;
    if (chunks.empty() || chunks.back().size() >= kChunk) chunks.emplace_back().reserve(kChunk + (1 << 16));
    const size_t before = chunks.back().size();
    entry(chunks.back(), key, value);
    bytes += chunks.back().size() - before;
    ++count;
}

void SnapshotImage::add(const std::string& key, const Record& r) { keys_.add(key, r); }
void SnapshotImage::add(const std::string& key, const ColdFile::Ref& ref) { cold_.add(key, ref); }

// Un rehash muta cheile intre bucket-uri, deci lista se reia de la zero; tabela cel putin se
// dubleaza de fiecare data, deci se intampla rar. Ce s-a adaugat cu add() se poate uita atunci:
// cheia e in RAM sau in index, iar ce se parcurge de aici incolo o gaseste.
bool SnapshotImage::walk(const auto& map, Section& out) {
    if (bucket_ == 0 || buckets_ != map.bucket_count()) {
        out = {};
        bucket_ = 0;
        buckets_ = map.bucket_count();
    }
    const size_t end = std::min(bucket_ + 1024, buckets_), full = out.bytes + (1 << 20);
    for (; bucket_ < end && out.bytes < full; ++bucket_) {
        for (auto it = map.begin(bucket_); it != map.end(bucket_); ++it) out.add(it->first, it->second);
    }
    if (bucket_ < buckets_) return false;
    bucket_ = 0;
    return true;
}

bool SnapshotImage::step(const Room& room, const uint64_t watermark) {
    // cold storage dupa RAM: o cheie evictata inainte sa-i vina randul e gasita in index
    const bool done = phase_ == 0 ? walk(room.keys, keys_)
                    : phase_ == 1 ? walk(room.cold.index, cold_)
                                  : walk(room.tombstones, tombs_);
    if (!done || ++phase_ < 3) return false;
    header_ = header(at_, watermark, room.cold.generation, keys_.count, cold_.count, tombs_.count);
    return true;
}

io::Task<bool> SnapshotManager::write_image(io::EventLoop& loop, const std::string& room_name, SnapshotImage& image,
                                            const int cold_fd, const int delay_ms) {
    if (cold_fd >= 0) {
        const int synced = co_await loop.fdatasync(cold_fd);
        if (synced < 0) co_return false;
    }
    if (delay_ms > 0) co_await loop.sleep(std::chrono::milliseconds(delay_ms));
    SnapshotFile file(room_name);
    std::string batch = std::move(image.header_);
    size_t full = 1 << 20;
    for (auto* section : {&image.keys_, &image.cold_, &image.tombs_}) {
        for (std::string& chunk : section->chunks) {
            batch += chunk;
            chunk = {};
            if (batch.size() < full) continue;
            co_await file.write(loop, batch);
            batch.clear();
            // suma de control tine bucla ocupata ~1 ms pe MB
            const std::chrono::nanoseconds slice = co_await loop.yield();
            full = std::max<size_t>(1, slice / std::chrono::milliseconds(1)) << 20;
        }
    }
    const bool saved = co_await file.commit(loop, std::move(batch));
    co_return saved;
}

bool SnapshotManager::hibernate_room(Room& room, PoolAllocator<Record, 1024>& pool, const uint64_t watermark,
                                     const int delay_ms) {
    // testele vad ca nimic altceva nu asteapta dupa snapshot
    if (delay_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
    SnapshotFile file(room.name);
    // in bucati: putine syscall-uri, fara tampon de marimea intregii camere in memorie
    std::string buf = header(room.logged, watermark, room.cold.generation, room.keys.size(), room.cold.index.size(),
                             room.tombstones.size());
    const auto put = [&](const auto& map) {
        for (const auto& [key, value] : map) {
            entry(buf, key, value);
            if (buf.size() < (1 << 16)) continue;
            file.write(buf);
            buf.clear();
        }
    };
    put(room.keys);
    put(room.cold.index);
    put(room.tombstones);
    file.write(buf);
    if (!file.commit()) return false;

    destroy_all_records(room.keys, pool);
    return true;
}
