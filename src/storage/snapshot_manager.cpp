#include "snapshot_manager.h"
#include "fs_util.h"
#include "../core/hlc.h"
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
        // o cheie e fie in RAM, fie in index; o inregistrare are cel putin headerul ei
        if (!in.ok || len < ColdFile::kHeader || off > INT64_MAX || len > INT64_MAX - off || loaded.contains(key) ||
            !cold.index.try_emplace(std::move(key), ColdFile::Ref{off, len}).second) {
            in.ok = false;
            break;
        }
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
    class SnapshotFile {
    public:
        // delay_ms (SOMNIUM_SNAPSHOT_DELAY_MS): testele vad ca nimic altceva nu asteapta dupa snapshot
        SnapshotFile(const std::string& room_name, const int delay_ms)
            : name(room_name), path(snapshot_path(room_name)), tmp(path + ".tmp") {
            if (delay_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
            fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | O_CLOEXEC, 0600);
            if (fd < 0) fail("nu pot crea fisierul temporar");
        }

        void write(const std::string_view data) {
            if (!ok) return;
            sum = SnapshotManager::checksum(data, sum);
            if (!fsutil::write_all(fd, data.data(), data.size())) fail("scriere esuata");
        }

        bool commit() {
            const uint64_t total = sum;
            write({reinterpret_cast<const char*>(&total), sizeof(total)});
            if (ok && !fsutil::sync_fd(fd)) fail("fdatasync a esuat");
            if (fd >= 0 && ::close(fd) != 0 && ok) fail("close esuat");
            // rename atomic, dar VALIDAT: daca esueaza, inregistrarile raman in RAM
            if (ok && ::rename(tmp.c_str(), path.c_str()) != 0) fail("rename esuat");
            if (ok) fsutil::sync_dir();
            else if (fd >= 0) ::unlink(tmp.c_str());
            return ok;
        }

    private:
        std::string name, path, tmp;
        int fd = -1;
        uint64_t sum = SnapshotManager::checksum({});
        bool ok = true;

        void fail(const char* what) {
            fprintf(stderr, "Snapshot '%s': %s: %s\n", name.c_str(), what, strerror(errno));
            ok = false;
        }
    };

    // tot formatul v3, in afara de suma finala; feed(date, lungime)
    template <typename Feed>
    void encode(const Room& room, const uint64_t watermark, const Feed& feed) {
        const auto number = [&](const auto v) { feed(reinterpret_cast<const char*>(&v), sizeof(v)); };
        const auto text = [&](const std::string& v) {
            number(static_cast<uint64_t>(v.size()));
            feed(v.data(), v.size());
        };

        std::string header(SNAPSHOT_MAGIC);
        header.append(reinterpret_cast<const char*>(&SNAPSHOT_VERSION), sizeof(SNAPSHOT_VERSION));
        for (const uint64_t v : {room.logged.segment, room.logged.offset, watermark, room.cold.generation,
                                 uint64_t{room.keys.size()}, uint64_t{room.cold.index.size()},
                                 uint64_t{room.tombstones.size()}}) {
            header.append(reinterpret_cast<const char*>(&v), sizeof(v));
        }
        feed(header.data(), header.size());
        number(SnapshotManager::checksum(header));
        for (const auto& [key, rec] : room.keys) {
            text(key);
            text(rec->value);
            number(rec->expire_at);
            number(rec->timestamp_ms);
            number(rec->node_id);
        }
        for (const auto& [key, ref] : room.cold.index) {
            text(key);
            number(ref.off);
            number(ref.len);
        }
        for (const auto& [key, v] : room.tombstones) {
            text(key);
            number(v.ts);
            number(v.node);
        }
    }
} // namespace

std::string SnapshotManager::image(const Room& room, const uint64_t watermark) {
    std::string out;
    out.reserve(room.bytes); // costul estimat e peste ce ocupa inregistrarile in fisier
    encode(room, watermark, [&](const char* data, const size_t n) { out.append(data, n); });
    return out;
}

bool SnapshotManager::write_image(const std::string& room_name, const std::string& image, const int cold_fd,
                                  const int delay_ms) {
    if (cold_fd >= 0 && !fsutil::sync_fd(cold_fd)) return false;
    SnapshotFile file(room_name, delay_ms);
    file.write(image);
    return file.commit();
}

bool SnapshotManager::hibernate_room(Room& room, PoolAllocator<Record, 1024>& pool, const uint64_t watermark,
                                     const int delay_ms) {
    SnapshotFile file(room.name, delay_ms);
    // in bucati: putine syscall-uri, fara tampon de marimea intregii camere in memorie
    std::string buf;
    encode(room, watermark, [&](const char* data, const size_t n) {
        buf.append(data, n);
        if (buf.size() < (1 << 16)) return;
        file.write(buf);
        buf.clear();
    });
    file.write(buf);
    if (!file.commit()) return false;

    destroy_all_records(room.keys, pool);
    return true;
}
