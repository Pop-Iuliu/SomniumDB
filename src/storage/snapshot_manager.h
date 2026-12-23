#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>
#include "../core/record.h"
#include "../core/pool_allocator.h"
#include "../core/room.h"

// Snapshot-ul unei camere e un checkpoint: spune pana unde acopera jurnalul, deci pornirea
// sare inregistrarile de dinainte si nu incarca o camera adormita. Format (v3), intregi
// little-endian pe 64 de biti unde nu scrie altfel:
//   "RSNP" | u32 versiune | segment | offset | watermark | generatia fisierului cold
//   | nr. inregistrari | nr. chei cold | nr. tombstone-uri | suma headerului
//   inregistrare: klen | key | vlen | value | expire_at | timestamp | u32 node_id
//   cheie cold:   klen | key | offset | lungime
//   tombstone:    klen | key | timestamp | u32 node_id
//   | suma de control a tuturor octetilor de dinainte (FNV-1a)
// v2 ("RSNP" | u32 2 | nr. | inregistrari) si v1 (fara magic, inregistrari fara versiune)
// se citesc in continuare: nu acopera nimic din jurnal si nu au chei cold.
class SnapshotManager {
public:
    enum class Wake { Loaded, Missing, Unreadable };
    // Camera e atinsa doar dupa o incarcare completa si valida. Un fisier ilizibil sau
    // corupt ramane pe loc, neatins; apelantul decide si scrie in log. Un snapshot disparut
    // al unei camere care a avut unul (Room::logged) e tot Unreadable, nu o camera goala.
    // watermark: cel de la scriere (0 la formatele vechi).
    static Wake wakeup_room(Room& room, PoolAllocator<Record, 1024>& pool, uint64_t* watermark);

    // continutul unui snapshot, fara fisier (si pentru fuzzing); false = corupt, camera neatinsa
    static bool parse(std::string_view data, Room& room, PoolAllocator<Record, 1024>& pool, uint64_t* watermark);
    static uint64_t checksum(std::string_view data, uint64_t h = 0xcbf29ce484222325ull);

    // true doar pentru un fisier REGULAR de snapshot (stat ieftin, nu citeste datele)
    static bool has_snapshot(const std::string& room_name);

    // camerele cu snapshot si pozitia din header ({} pentru v1/v2 sau un header ilizibil).
    // Doar suma headerului e verificata aici; restul, la incarcarea camerei
    static std::vector<std::pair<std::string, LogPosition>> list();

    // PER-10: checkpoint-ul unei camere active, in doi pasi. image: starea camerei in memorie,
    // sub lock-ul ei (thread-ul de comenzi); write_image: pe alt thread, valorile cold pe disc
    // (cold_fd, -1 = niciuna), apoi snapshot-ul. false = snapshot-ul vechi ramane.
    static std::string image(const Room& room, uint64_t watermark);
    static bool write_image(const std::string& room_name, const std::string& image, int cold_fd, int delay_ms);

    // true = snapshot validat (write+fsync+close+rename) si inregistrarile
    // eliberate. false = persistenta a esuat: inregistrarile raman in RAM.
    // Starea camerei o gestioneaza apelantul (Database), care a sincronizat deja fisierul
    // cold. delay_ms: intarziere de test inainte de scriere (SOMNIUM_SNAPSHOT_DELAY_MS).
    static bool hibernate_room(Room& room, PoolAllocator<Record, 1024>& pool, uint64_t watermark, int delay_ms);
};
