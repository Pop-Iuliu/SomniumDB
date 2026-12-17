#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <unordered_map>
#include "../core/record.h"
#include "../config.h"
#include "../core/pool_allocator.h"
#include "../core/room.h"
#include "../utils/count_min_sketch.h"

// Cold storage: inregistrarile evict-uite (valoare, expirare absoluta,
// versiune CRDT) stau in fisierul append-only cold.bin, iar un index in RAM
// (camera, cheie) -> ultima inregistrare e sursa de adevar. O cheie e fie in
// RAM, fie in index, niciodata in ambele: reincarcarea o scoate din index,
// deci un DEL sau o expirare in RAM nu pot invia o valoare veche de pe disc.
//
// Fisierul traieste cat procesul: la pornire il trunchiem, iar redarea AOF-ului
// il reconstruieste evictand peste buget, ca o comanda live. De aceea nu sunt
// necesari markeri de stergere pe disc. Folosit doar de thread-ul de comenzi.
class EvictionManager {
public:
    explicit EvictionManager(const Config& cfg);
    ~EvictionManager();

    void record_access(const std::string& key) { cms.record_access(key); }

    // true daca inca `extra` octeti rezidenti incap in SOMNIUM_MAXMEMORY (0 = fara limita)
    bool fits(const size_t extra) const {
        return max_bytes == 0 || global_metrics.resident_bytes.load(std::memory_order_relaxed) + extra <= max_bytes;
    }

    // muta cheile cele mai putin folosite in cold storage pana camera respecta
    // limita de chei (SOMNIUM_MAX_KEYS) si totalul respecta bugetul in octeti
    // (SOMNIUM_MAXMEMORY); o scriere esuata lasa inregistrarea in RAM
    void evict_despised_keys(Room& room, PoolAllocator<Record, 1024>& pool);

    // o citire esuata din cold storage: cheia exista, dar valoarea ei nu poate fi citita
    struct ReadError {};

    // scoate cheia din cold storage (apelantul o muta in RAM);
    // nullopt = absenta, distinct de o valoare goala. O citire esuata arunca
    // ReadError si lasa cheia in index: un raspuns "absenta" ar lasa o comanda
    // sa o suprascrie sau sa raporteze 0 sters, iar valoarea veche ar reveni mai tarziu
    std::optional<Record> take(const std::string& room_name, const std::string& key);

    // rescrie doar inregistrarile vii si neexpirate; fisierul si indexul nou se
    // publica impreuna, doar daca toate scrierile au reusit. Intoarce octetii
    // recuperati sau -1 la esec (fisierul si indexul vechi raman in uz).
    long long compact(long long now_ms);

    // STAB-2: compactare automata cand octetii obsoleti trec de jumatate din fisier si
    // de kAutoCompactMin (fisierul ramane sub 2 x datele vii + minimul); dupa o
    // compactare esuata, urmatoarea asteapta ca fisierul sa mai creasca cu minimul
    bool compact_due() const {
        return obsolete_bytes >= kAutoCompactMin && 2 * obsolete_bytes > file_bytes && file_bytes >= retry_at;
    }

    // fiecare cheie din cold storage, cu inregistrarea ei (rescrierea AOF);
    // false = o citire a esuat
    bool for_each(const std::function<void(const std::string& room, const std::string& key, const Record&)>& fn) const;

private:
    struct ColdRef {
        uint64_t off;
        uint64_t len;
    };

    CountMinSketch cms;
    std::unordered_map<std::string, std::unordered_map<std::string, ColdRef>> index;
    int fd = -1;
    uint64_t file_bytes = 0;
    uint64_t obsolete_bytes = 0;
    uint64_t retry_at = 0; // marimea de la care se reincearca o compactare esuata
    static constexpr uint64_t kAutoCompactMin = 64ull << 20; // ca SOMNIUM_AOF_REWRITE_MIN_BYTES
    uint64_t max_keys_per_room; // SOMNIUM_MAX_KEYS
    uint64_t max_bytes;         // SOMNIUM_MAXMEMORY; 0 = fara limita

    void publish_metrics() const;
};
