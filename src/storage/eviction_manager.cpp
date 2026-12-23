#include "eviction_manager.h"
#include "fs_util.h"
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
    std::string cold_path(const Room& room, const uint64_t generation) {
        return "room_" + room.name + "." + std::to_string(generation) + ".cold";
    }

    // deschide fisierul camerei; il creeaza la prima evictare. Unul care ar trebui sa
    // existe nu se inlocuieste pe tacute cu unul gol.
    // O_NOFOLLOW: un link pus in director nu ne face sa golim alt fisier
    bool open_cold(Room& room) {
        ColdFile& c = room.cold;
        if (c.fd < 0) {
            const int create = c.file_bytes == 0 ? O_CREAT | O_TRUNC : 0;
            c.fd = ::open(cold_path(room, c.generation).c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | create, 0600);
        }
        return c.fd >= 0;
    }

    // inregistrare: expire_at(i64) | timestamp_ms(u64) | node_id(u32) | valoare
    // (lungimea valorii rezulta din lungimea tinuta in index)
    constexpr size_t kHeader = sizeof(long long) + sizeof(uint64_t) + sizeof(uint32_t);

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
    // redarea reconstruieste tot; cold.bin e fisierul unic al versiunilor de dinainte de PER-7
    std::error_code ec;
    std::vector<std::string> old{"cold.bin"};
    for (std::filesystem::directory_iterator it(".", ec), end; !ec && it != end; it.increment(ec)) {
        std::string name = it->path().filename().string();
        if (name.starts_with("room_") && name.ends_with(".cold")) old.push_back(std::move(name));
    }
    for (const std::string& name : old) ::unlink(name.c_str());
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

        c.index[it->first] = {c.file_bytes, data.size()};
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
    return decode(raw);
}

bool EvictionManager::for_each(const Room& room, const std::function<void(const std::string& key, const Record&)>& fn) {
    const ColdFile& c = room.cold;
    if (c.index.empty()) return true;
    const int fd = c.fd >= 0 ? c.fd : ::open(cold_path(room, c.generation).c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    bool ok = fd >= 0;
    std::string raw;
    for (auto it = c.index.begin(); ok && it != c.index.end(); ++it) {
        raw.resize(it->second.len);
        ok = fsutil::pread_all(fd, raw.data(), raw.size(), static_cast<off_t>(it->second.off));
        if (ok) fn(it->first, decode(raw));
    }
    if (fd >= 0 && fd != c.fd) ::close(fd);
    return ok;
}

long long EvictionManager::compact(Room& room, const long long now_ms) {
    ColdFile& c = room.cold;
    if (c.file_bytes == 0) return 0;
    c.retry_at = c.file_bytes + kAutoCompactMin; // un disc plin nu reincearca la fiecare comanda
    const std::string next = cold_path(room, c.generation + 1);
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
    ::unlink(cold_path(room, c.generation).c_str());
    const uint64_t reclaimed = c.file_bytes - size;
    global_metrics.cold_file_bytes.fetch_sub(reclaimed, std::memory_order_relaxed);
    global_metrics.cold_obsolete_bytes.fetch_sub(c.obsolete_bytes, std::memory_order_relaxed);
    global_metrics.cold_reclaimed_bytes.fetch_add(reclaimed, std::memory_order_relaxed);
    c = {.index = std::move(fresh), .fd = out, .generation = c.generation + 1, .file_bytes = size};
    return static_cast<long long>(reclaimed);
}
