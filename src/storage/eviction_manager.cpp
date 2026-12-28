#include "eviction_manager.h"
#include "fs_util.h"
#include "snapshot_manager.h"
#include "../io/event_loop.h"
#include "../server/metrics.h"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <random>
#include <fcntl.h>
#include <unistd.h>

namespace {
    // generatia e mereu ultima, deci doua camere nu pot avea acelasi fisier
    std::string cold_path(const std::string& room, const uint64_t generation) {
        return "room_" + room + "." + std::to_string(generation) + ".cold";
    }

    // deschide fisierul camerei; il creeaza la prima evictare. Unul care ar trebui sa
    // existe nu se inlocuieste pe tacute cu unul gol.
    // O_NOFOLLOW: un link pus in director nu ne face sa golim alt fisier
    bool open_cold(Room& room) {
        ColdFile& c = room.cold;
        if (c.fd < 0) {
            const int create = c.file_bytes == 0 ? O_CREAT | O_TRUNC : 0;
            c.fd = ::open(cold_path(room.name, c.generation).c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | create, 0600);
        }
        return c.fd >= 0;
    }

    constexpr size_t kHeader = ColdFile::kHeader;

    std::string encode(const Record& r) {
        std::string out(kHeader, '\0');
        std::memcpy(out.data(), &r.expire_at, sizeof(r.expire_at));
        std::memcpy(out.data() + 8, &r.timestamp_ms, sizeof(r.timestamp_ms));
        std::memcpy(out.data() + 16, &r.node_id, sizeof(r.node_id));
        out += r.value;
        return out;
    }

    Record decode(const std::string& raw) {
        Record r(raw.substr(kHeader), 0);
        std::memcpy(&r.expire_at, raw.data(), sizeof(r.expire_at));
        std::memcpy(&r.timestamp_ms, raw.data() + 8, sizeof(r.timestamp_ms));
        std::memcpy(&r.node_id, raw.data() + 16, sizeof(r.node_id));
        return r;
    }
} // namespace

EvictionManager::EvictionManager(const Config& cfg) : max_keys_per_room(cfg.max_keys), max_bytes(cfg.maxmemory) {
    ::unlink("cold.bin"); // fisierul unic al versiunilor de dinainte de PER-7
    constexpr std::string_view prefix = "room_", suffix = ".cold";
    std::error_code ec;
    for (std::filesystem::directory_iterator it(".", ec), end; !ec && it != end; it.increment(ec)) {
        const std::string file = it->path().filename().string();
        if (!file.starts_with(prefix) || !file.ends_with(suffix)) continue;
        const std::string id = file.substr(prefix.size(), file.size() - prefix.size() - suffix.size());
        const size_t dot = id.rfind('.');
        uint64_t generation = 0;
        if (dot == std::string::npos || !fsutil::parse_u64(id.substr(dot + 1), &generation)) continue;
        // ce generatie numeste snapshot-ul se stie sigur abia dupa verificarea sumei lui
        leftovers[id.substr(0, dot)].push_back(generation);
    }
    std::erase_if(leftovers, [](const auto& entry) {
        if (SnapshotManager::has_snapshot(entry.first)) return false;
        for (const uint64_t g : entry.second) ::unlink(cold_path(entry.first, g).c_str());
        return true;
    });
}

bool EvictionManager::open(Room& room) {
    return room.cold.index.empty() || open_cold(room);
}

bool EvictionManager::sync(Room& room) {
    return room.cold.index.empty() || (open_cold(room) && fsutil::sync_fd(room.cold.fd));
}

void EvictionManager::saved(Room& room) {
    ColdFile& c = room.cold;
    if (c.saved_generation != 0 && c.saved_generation != c.generation) {
        ::unlink(cold_path(room.name, c.saved_generation).c_str());
    }
    c.saved_generation = c.generation;
}

void EvictionManager::loaded(const Room& room) {
    const auto it = leftovers.find(room.name);
    if (it == leftovers.end()) return;
    for (const uint64_t g : it->second) {
        if (g != room.cold.saved_generation) ::unlink(cold_path(room.name, g).c_str());
    }
    leftovers.erase(it);
}

void EvictionManager::close(Room& room) {
    if (room.cold.fd >= 0) ::close(room.cold.fd);
    room.cold.fd = -1;
}

void EvictionManager::evict_despised_keys(Room& room, PoolAllocator<Record, 1024>& pool) {
    constexpr int SAMPLE_SIZE = 5;
    constexpr int EXTRA_SAMPLES = 64;
    static std::mt19937 rng(std::random_device{}());
    ColdFile& c = room.cold;

    // ponytail: evictam doar din camera scrisa; daca alte camere tin bugetul,
    // aceasta ramane fara RAM (cheile ei raman citibile din cold storage)
    while (!room.keys.empty() && (room.keys.size() > max_keys_per_room || !fits(0))) {
        // LFU aproximativ: cea mai rara dintre cateva chei esantionate
        const std::string* victim = nullptr;
        uint16_t lowest = 0xFFFF;
        std::uniform_int_distribution<size_t> dist(0, room.keys.bucket_count() - 1);
        const auto sample = [&] {
            size_t bucket = dist(rng);
            while (room.keys.bucket_size(bucket) == 0) bucket = (bucket + 1) % room.keys.bucket_count();
            const std::string& candidate = room.keys.begin(bucket)->first;
            if (const uint16_t freq = cms.estimate_frequency(candidate); !victim || freq < lowest) {
                lowest = freq;
                victim = &candidate;
            }
        };
        for (int i = 0; i < SAMPLE_SIZE; ++i) sample();
        // esantionul a prins doar chei fierbinti: cautam una rece, dar marginit. Contoarele
        // nu scad niciodata, deci dupa ~40k accesari (10 x latimea sketch-ului) nicio cheie
        // nu mai pare rece, iar parcurgerea completa a camerei la fiecare evictare scadea
        // SET-urile peste SOMNIUM_MAX_KEYS de ~60 de ori (50k chei; liniar cu marimea camerei)
        if (lowest > 10) {
            for (int i = 0; i < EXTRA_SAMPLES && lowest > 2; ++i) sample();
        }

        const auto it = room.keys.find(*victim);
        const std::string data = encode(*it->second);
        // la capatul logic, nu cu O_APPEND: o scriere partiala (ENOSPC) ar fi decalat toate
        // inregistrarile urmatoare fata de offseturile din index (citiri cu valoarea altei chei)
        if (!open_cold(room) || !fsutil::pwrite_all(c.fd, data.data(), data.size(), static_cast<off_t>(c.file_bytes))) {
            fprintf(stderr, "Cold storage: scriere esuata (%s), cheile raman in RAM\n", strerror(errno));
            break;
        }

        const ColdFile::Ref ref{c.file_bytes, data.size()};
        c.index[it->first] = ref;
        if (room.image) room.image->add(it->first, ref);
        c.file_bytes += data.size();
        global_metrics.cold_file_bytes.fetch_add(data.size(), std::memory_order_relaxed);
        global_metrics.keys_evicted.fetch_add(1, std::memory_order_relaxed);
        global_metrics.keys_in_ram.fetch_sub(1, std::memory_order_relaxed);
        room.charge(-static_cast<long long>(record_cost(it->first, *it->second)));
        pool.destroy(it->second);
        room.keys.erase(it);
    }
}

std::optional<Record> EvictionManager::take(Room& room, const std::string& key) {
    ColdFile& c = room.cold;
    const auto it = c.index.find(key);
    if (it == c.index.end()) return std::nullopt;

    const ColdFile::Ref ref = it->second;
    std::string raw(ref.len, '\0');
    if (!open_cold(room) || !fsutil::pread_all(c.fd, raw.data(), raw.size(), static_cast<off_t>(ref.off))) {
        fprintf(stderr, "Cold storage: citire esuata: %s\n", strerror(errno));
        throw ReadError{};
    }

    c.index.erase(it);
    c.obsolete_bytes += ref.len;
    global_metrics.cold_obsolete_bytes.fetch_add(ref.len, std::memory_order_relaxed);
    Record r = decode(raw);
    if (room.image) room.image->add(key, r);
    return r;
}

int EvictionManager::open_file(const std::string& room_name, const uint64_t generation) {
    return ::open(cold_path(room_name, generation).c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
}

// ponytail: ce nu e in page cache vine cate o inregistrare pe iteratie; mai multe citiri deodata
// daca trimiterea unei camere cold de pe un disc lent conteaza
io::Task<std::optional<Record>> EvictionManager::read(io::EventLoop& loop, const int fd, const ColdFile::Ref ref) {
    std::string raw(ref.len, '\0');
    const bool ok = co_await io::read_all(loop, fd, raw.data(), raw.size(), ref.off);
    if (!ok) co_return std::nullopt;
    co_return decode(raw);
}

long long EvictionManager::compact(Room& room, const long long now_ms) {
    ColdFile& c = room.cold;
    if (c.file_bytes == 0) return 0;
    c.retry_at = c.file_bytes + kAutoCompactMin; // un disc plin nu reincearca la fiecare comanda
    const std::string next = cold_path(room.name, c.generation + 1);
    const int out = ::open(next.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600); // devine fd
    if (out < 0) {
        fprintf(stderr, "Compactare: nu pot crea %s: %s\n", next.c_str(), strerror(errno));
        return -1;
    }

    decltype(c.index) fresh;
    uint64_t size = 0;
    bool ok = open_cold(room);
    std::string raw;
    std::string buf; // STAB-2: compactarea opreste clientii; un write() per MB, nu per inregistrare
    for (auto it = c.index.begin(); ok && it != c.index.end(); ++it) {
        const auto& [key, ref] = *it;
        raw.resize(ref.len);
        ok = fsutil::pread_all(c.fd, raw.data(), raw.size(), static_cast<off_t>(ref.off));
        if (!ok) break;
        Record head; // doar termenul: decode() ar copia si valoarea
        std::memcpy(&head.expire_at, raw.data(), sizeof(head.expire_at));
        if (head.expired(now_ms)) continue; // expirata: recuperata
        buf += raw;
        if (buf.size() >= (1 << 20)) {
            ok = fsutil::write_all(out, buf.data(), buf.size());
            buf.clear();
        }
        fresh[key] = {size, ref.len};
        size += ref.len;
    }
    ok = ok && fsutil::write_all(out, buf.data(), buf.size());

    if (!ok) {
        fprintf(stderr, "Compactare esuata: %s (fisierul vechi ramane in uz)\n", strerror(errno));
        ::close(out);
        ::unlink(next.c_str());
        return -1;
    }

    close(room);
    if (c.generation != c.saved_generation) ::unlink(cold_path(room.name, c.generation).c_str());
    const uint64_t reclaimed = c.file_bytes - size;
    global_metrics.cold_file_bytes.fetch_sub(reclaimed, std::memory_order_relaxed);
    global_metrics.cold_obsolete_bytes.fetch_sub(c.obsolete_bytes, std::memory_order_relaxed);
    global_metrics.cold_reclaimed_bytes.fetch_add(reclaimed, std::memory_order_relaxed);
    c = {.index = std::move(fresh), .fd = out, .generation = c.generation + 1,
         .saved_generation = c.saved_generation, .file_bytes = size};
    return static_cast<long long>(reclaimed);
}
