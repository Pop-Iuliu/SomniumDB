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

bool SnapshotManager::discard(const std::string& room_name) {
    return !has_snapshot(room_name) || ::unlink(snapshot_path(room_name).c_str()) == 0;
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

bool SnapshotManager::hibernate_room(Room& room, PoolAllocator<Record, 1024>& pool, const uint64_t watermark,
                                     const int delay_ms) {
    // SOMNIUM_SNAPSHOT_DELAY_MS tine thread-ul de intretinere ocupat, ca testele
    // sa vada ca sincronizarea AOF nu mai asteapta dupa snapshot.
    if (delay_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));

    const std::string filename = snapshot_path(room.name);
    const std::string tmpname = filename + ".tmp";

    const int fd = ::open(tmpname.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW, 0600);
    if (fd < 0) {
        fprintf(stderr, "Snapshot '%s': nu pot crea fisierul temporar: %s\n", room.name.c_str(), strerror(errno));
        return false;
    }

    // scriere in buffer cu flush periodic: putine syscall-uri, fara tampon
    // de marimea intregii camere in memorie
    std::string buf;
    buf.reserve(1 << 16);
    bool ok = true;
    uint64_t sum = checksum({});
    const auto flush_buf = [&]() {
        if (!ok || buf.empty()) return;
        sum = checksum(buf, sum);
        if (!fsutil::write_all(fd, buf.data(), buf.size())) {
            fprintf(stderr, "Snapshot '%s': scriere esuata: %s\n", room.name.c_str(), strerror(errno));
            ok = false;
        }
        buf.clear();
    };
    const auto feed = [&](const void* p, const size_t n) {
        buf.append(static_cast<const char*>(p), n);
        if (buf.size() >= (1 << 16)) flush_buf();
    };

    const auto number = [&](const auto v) { feed(&v, sizeof(v)); };
    const auto text = [&](const std::string& v) {
        number(static_cast<uint64_t>(v.size()));
        feed(v.data(), v.size());
    };

    feed(SNAPSHOT_MAGIC.data(), SNAPSHOT_MAGIC.size());
    number(SNAPSHOT_VERSION);
    for (const uint64_t v : {room.logged.segment, room.logged.offset, watermark, room.cold.generation,
                             uint64_t{room.keys.size()}, uint64_t{room.cold.index.size()},
                             uint64_t{room.tombstones.size()}}) {
        number(v);
    }
    number(checksum(buf));
    for (const auto& [key, rec] : room.keys) {
        text(key);
        text(rec->value);
        number(rec->expire_at);
        number(rec->timestamp_ms);
        number(rec->node_id);
        if (!ok) break;
    }
    for (const auto& [key, ref] : room.cold.index) {
        text(key);
        number(ref.off);
        number(ref.len);
        if (!ok) break;
    }
    for (const auto& [key, v] : room.tombstones) {
        text(key);
        number(v.ts);
        number(v.node);
        if (!ok) break;
    }
    flush_buf();
    number(sum);
    flush_buf();

    if (!ok || !fsutil::sync_fd(fd)) {
        if (ok) fprintf(stderr, "Snapshot '%s': fdatasync a esuat: %s\n", room.name.c_str(), strerror(errno));
        ::close(fd);
        ::unlink(tmpname.c_str());
        return false;
    }
    if (::close(fd) != 0) {
        fprintf(stderr, "Snapshot '%s': close esuat: %s\n", room.name.c_str(), strerror(errno));
        ::unlink(tmpname.c_str());
        return false;
    }

    // rename atomic, dar VALIDAT: daca esueaza, inregistrarile raman in RAM
    // (vechiul cod le elibera indiferent de rezultatul redenumirii)
    if (::rename(tmpname.c_str(), filename.c_str()) != 0) {
        fprintf(stderr, "Snapshot '%s': rename esuat: %s\n", room.name.c_str(), strerror(errno));
        ::unlink(tmpname.c_str());
        return false;
    }
    fsutil::sync_dir();

    destroy_all_records(room.keys, pool);
    return true;
}
