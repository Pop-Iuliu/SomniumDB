#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <mutex>
#include "record.h"
#include "../server/metrics.h"

// Ciclul de viata: Sleeping -> Loading -> Active -> Hibernating -> Sleeping.
//
// Contract de lock-uri si ownership:
//   - `keys`, `cold`, `tombstones` si orice tranzitie de stare se ating doar sub room_mutex; sub
//     lock starea nu e niciodata Loading. Hibernating: o camera nefolosita se
//     salveaza; prima comanda pentru ea o face la loc Active si nu asteapta
//   - `state` si `last_access_time` sunt atomice: watchdog-ul si inspectia
//     le citesc fara sa astepte dupa I/O-ul de snapshot al camerei
//   - ordinea: rooms_mutex inaintea room_mutex, niciodata invers
//   - orice stare in afara de Sleeping ocupa un loc din bugetul de camere active
//   - camerele nu se sterg din registru: un shared_ptr obtinut inainte de
//     hibernare indica mereu camera inregistrata
enum class RoomState { Sleeping, Loading, Active, Hibernating };

class SnapshotImage; // snapshot_manager.h

// costul estimat al unei inregistrari in RAM: cheie, valoare si o regie fixa
// (Record, nodul din hashmap, headerul cheii). O estimare, nu contabilitate de alocator.
constexpr size_t kRecordOverhead = sizeof(Record) + sizeof(std::string) + 2 * sizeof(void*);
inline size_t record_cost(const std::string& key, const Record& r) {
    return key.size() + r.value.size() + kRecordOverhead;
}

// versiunea CRDT a unei scrieri sau stergeri: (timestamp HLC, nod), ordonata lexicografic
struct Version {
    uint64_t ts = 0;
    uint32_t node = 0;
    auto operator<=>(const Version&) const = default;
};

// cold storage-ul camerei (eviction_manager.h): fisierul room_<nume>.<generatie>.cold
// si indexul lui; cat camera doarme, indexul e doar in snapshot
struct ColdFile {
    // inregistrare: expire_at(i64) | timestamp_ms(u64) | node_id(u32) | valoare
    // (lungimea valorii rezulta din lungimea tinuta in index)
    static constexpr size_t kHeader = sizeof(long long) + sizeof(uint64_t) + sizeof(uint32_t);
    struct Ref {
        uint64_t off;
        uint64_t len;
    };
    std::unordered_map<std::string, Ref> index;
    int fd = -1; // deschis la prima folosire, doar cat camera e activa
    uint64_t generation = 1; // compactarea o scrie pe urmatoarea
    uint64_t saved_generation = 0; // cea numita de snapshot-ul de pe disc (0 = niciuna): nu se sterge
    uint64_t file_bytes = 0;
    uint64_t obsolete_bytes = 0;
    uint64_t retry_at = 0; // marimea de la care se reincearca o compactare esuata
};

class Room {
public:
    std::string name;
    std::unordered_map<std::string, Record*> keys;
    std::mutex room_mutex;
    std::atomic<long long> last_access_time{0};
    std::atomic<RoomState> state{RoomState::Sleeping};
    size_t bytes = 0; // octetii rezidenti estimati, sub room_mutex
    ColdFile cold;
    // PER-8: toate inregistrarile camerei pana aici sunt in starea ei (activa) sau in
    // snapshot (adormita); {} = camera n-a avut inca un snapshot
    LogPosition logged;
    // PER-10: primul segment cu o inregistrare a camerei pe care snapshot-ul de pe disc nu o
    // acopera (UINT64_MAX = niciuna). Segmentele de la el incolo raman pe disc. 0 cat timp
    // snapshot-ul e ilizibil: jurnalul poate fi singura copie
    std::atomic<uint64_t> first_uncovered{UINT64_MAX};
    // un checkpoint al camerei se face acum: nu hiberneaza si nu se compacteaza, altfel
    // imaginea mai veche ar inlocui un snapshot mai nou
    std::atomic<bool> imaging{false};
    // PER-11: imaginea in care se copiaza camera acum, in felii; nullptr = niciuna. O cheie care
    // trece intre RAM si cold storage nu lasa urma in jurnal, deci se adauga si aici
    SnapshotImage* image = nullptr;
    // snapshot ilizibil la pornire: camera ramane refuzata, fiindca inregistrarile ei din
    // jurnal au fost sarite
    bool unreadable = false;
    // S13: delete markers versionate, doar cu replicare. Unul se uita cand versiunea lui e
    // sub watermark: minimul frontierelor primite de la toti peer-ii (Wuu & Bernstein, PODC 1984)
    std::unordered_map<std::string, Version> tombstones;

    explicit Room(std::string name) : name(std::move(name)) {}

    // singurul loc prin care se schimba octetii: camera si totalul global
    void charge(const long long delta) {
        bytes += delta;
        global_metrics.resident_bytes.fetch_add(delta, std::memory_order_relaxed);
    }

    size_t keys_cost() const {
        size_t total = 0;
        for (const auto& [key, r] : keys) total += record_cost(key, *r);
        return total;
    }
};
