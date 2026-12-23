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
// versiune CRDT) stau in fisierul append-only al camerei, room_<nume>.<generatie>.cold,
// iar indexul ei din RAM (Room::cold) cheie -> ultima inregistrare e sursa de adevar.
// O cheie e fie in RAM, fie in index, niciodata in ambele: reincarcarea o scoate din
// index, deci un DEL sau o expirare in RAM nu pot invia o valoare veche de pe disc.
//
// Fisierele traiesc cat procesul: la pornire le stergem, iar redarea AOF-ului
// le reconstruieste evictand peste buget, ca o comanda live. De aceea nu sunt
// necesari markeri de stergere pe disc. Tot ce primeste o camera presupune room_mutex prins.
class EvictionManager {
public:
    explicit EvictionManager(const Config& cfg);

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
    std::optional<Record> take(Room& room, const std::string& key);

    // rescrie doar inregistrarile vii si neexpirate, in generatia urmatoare; fisierul si
    // indexul nou se publica impreuna, doar daca toate scrierile au reusit. Intoarce octetii
    // recuperati sau -1 la esec (fisierul si indexul vechi raman in uz).
    static long long compact(Room& room, long long now_ms);

    // STAB-2: compactare automata cand octetii obsoleti trec de jumatate din fisierul camerei
    // si de kAutoCompactMin (fisierul ramane sub 2 x datele vii + minimul); dupa o
    // compactare esuata, urmatoarea asteapta ca fisierul sa mai creasca cu minimul
    static bool compact_due(const ColdFile& c) {
        return c.obsolete_bytes >= kAutoCompactMin && 2 * c.obsolete_bytes > c.file_bytes && c.file_bytes >= c.retry_at;
    }

    // inchide descriptorul; urmatoarea folosire il redeschide
    static void close(Room& room);

    // fiecare cheie din cold storage-ul camerei, cu inregistrarea ei (rescrierea AOF);
    // false = o citire a esuat. Nu schimba camera: merge si pe una adormita, si in copilul fork-ului
    static bool for_each(const Room& room, const std::function<void(const std::string& key, const Record&)>& fn);

private:
    CountMinSketch cms;
    static constexpr uint64_t kAutoCompactMin = 64ull << 20; // ca SOMNIUM_AOF_REWRITE_MIN_BYTES
    uint64_t max_keys_per_room; // SOMNIUM_MAX_KEYS
    uint64_t max_bytes;         // SOMNIUM_MAXMEMORY; 0 = fara limita
};
