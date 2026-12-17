#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include "../core/record.h"
#include "../core/pool_allocator.h"
#include "../core/room.h"

// Format fisier snapshot (v2):
//   "RSNP" | uint32 version | size_t num_records
//   per record: klen | key | vlen | value | expire_at(i64) | timestamp_ms(u64) | node_id(u32)
// Fisierele v1 (fara magic) aveau doar: num_records, klen, key, vlen, value, expire_at.
class SnapshotManager {
public:
    enum class Wake { Loaded, Missing, Unreadable };
    // Snapshot-ul e citit intr-o stare temporara; camera e atinsa doar dupa o
    // incarcare completa si valida. Un fisier ilizibil sau corupt ramane pe loc,
    // neatins; apelantul decide si scrie in log.
    static Wake wakeup_room(Room& room, PoolAllocator<Record, 1024>& pool);

    // true doar pentru un fisier REGULAR de snapshot (stat ieftin, nu citeste datele)
    static bool has_snapshot(const std::string& room_name);

    // sterge snapshot-ul unei camere a carei stare traieste in RAM si in AOF
    static void discard(const std::string& room_name);

    // true = snapshot validat (write+fsync+close+rename) si inregistrarile
    // eliberate. false = persistenta a esuat: inregistrarile raman in RAM.
    // Starea camerei o gestioneaza apelantul (Database). delay_ms: intarziere
    // de test inainte de scriere (SOMNIUM_SNAPSHOT_DELAY_MS).
    static bool hibernate_room(Room& room, PoolAllocator<Record, 1024>& pool, int delay_ms);
};
