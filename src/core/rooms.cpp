// Ciclul de viata al camerelor: registrul, trezirea, hibernarea si comenzile ROOM.*.
// Lock-uri (room.h): rooms_mutex inaintea room_mutex, niciodata invers; activate()
// si hibernate() presupun room_mutex prins.
#include "database.h"
#include "../server/metrics.h"
#include <algorithm>
#include <utility>

std::shared_ptr<Room> Database::find_room(const std::string& name, const bool create) {
    {
        std::shared_lock lock(rooms_mutex);
        if (const auto it = rooms.find(name); it != rooms.end()) {
            return it->second;
        }
    }
    if (!create) return nullptr;

    std::unique_lock lock(rooms_mutex);
    auto& room = rooms[name];
    if (!room) room = std::make_shared<Room>(name);
    return room;
}

const char* Database::activate(Room& room, const bool recovery) {
    room.last_access_time = get_current_time_ms();
    if (room.state == RoomState::Hibernating) room.state = RoomState::Active; // se salva, dar e iar folosita
    if (room.state == RoomState::Active) return nullptr;
    if (room.unreadable) return SNAPSHOT_UNREADABLE;

    // rezervam locul inainte de I/O: bugetul nu poate fi depasit nici de
    // activari concurente, fara sa parcurgem registrul sub lock
    size_t active = active_rooms.load();
    do {
        if (active >= MAX_ACTIVE_ROOMS && !recovery) return ROOMS_FULL;
    } while (!active_rooms.compare_exchange_weak(active, active + 1));

    room.state = RoomState::Loading;
    // D4: un snapshot ilizibil refuza doar camera lui si ramane neatins. La recovery i se sar
    // si inregistrarile din jurnal, deci ramane refuzata chiar daca fisierul se repara intre timp
    uint64_t saved_watermark = 0;
    if (SnapshotManager::wakeup_room(room, record_pool, &saved_watermark) == SnapshotManager::Wake::Unreadable) {
        printf("Snapshot ilizibil pentru camera '%s'; comenzile ei sunt refuzate\n", room.name.c_str());
        room.unreadable = recovery;
        room.first_uncovered = 0; // pana se rezolva, niciun segment nu se mai sterge
        room.state = RoomState::Sleeping;
        active_rooms.fetch_sub(1);
        return SNAPSHOT_UNREADABLE;
    }
    // imaginea unui checkpoint poate tine chei pe care camera le uitase deja, la expirare: nu au voie
    // sa o scoata din buget. La recovery raman: un PERSIST din jurnal le poate gasi
    if (!recovery) {
        std::erase_if(room.keys, [&](const auto& entry) {
            if (!entry.second->expired(room.last_access_time)) return false;
            record_pool.destroy(entry.second);
            return true;
        });
    }
    const size_t cost = room.keys_cost();
    if (!recovery && !eviction.fits(cost)) {
        // camera nu incape in SOMNIUM_MAXMEMORY: renuntam la ce am incarcat;
        // snapshot-ul a ramas neatins, deci nu se schimba nimic
        for (const auto& [key, r] : room.keys) record_pool.destroy(r);
        room.keys.clear();
        room.cold = {};
        room.tombstones = {};
        room.state = RoomState::Sleeping;
        active_rooms.fetch_sub(1);
        return ROOMS_FULL;
    }
    global_metrics.keys_in_ram.fetch_add(room.keys.size(), std::memory_order_relaxed);
    room.charge(static_cast<long long>(cost));
    // tombstone-urile de sub watermark-ul salvat au fost uitate inainte de snapshot, deci
    // watermark-ul trebuie sa respinga in continuare scrierile pe care le-ar fi invins
    watermark_ = std::max(watermark_.load(), saved_watermark);
    std::erase_if(room.tombstones, [&](const auto& t) { return peer_count_ == 0 || t.second.ts <= watermark_; });
    global_metrics.tombstones.fetch_add(room.tombstones.size(), std::memory_order_relaxed);
    global_metrics.cold_file_bytes.fetch_add(room.cold.file_bytes, std::memory_order_relaxed);
    global_metrics.cold_obsolete_bytes.fetch_add(room.cold.obsolete_bytes, std::memory_order_relaxed);
    eviction.loaded(room);
    // tot ce are camera in jurnal e deja in starea ei; la recovery o spune replay_record
    if (!recovery) room.logged = aof.position();
    room.first_uncovered = UINT64_MAX;
    room.state = RoomState::Active;
    return nullptr;
}

bool Database::hibernate(Room& room) {
    if (room.state == RoomState::Sleeping) return true;

    room.state = RoomState::Hibernating;
    if (!EvictionManager::sync(room) || !SnapshotManager::hibernate_room(room, watermark_, snapshot_delay_ms_)) {
        room.state = RoomState::Active;
        return false;
    }
    EvictionManager::saved(room);
    room.first_uncovered = UINT64_MAX;
    Remains remains = put_to_sleep(room);
    while (!release(remains)) {}
    return true;
}

Database::Remains Database::put_to_sleep(Room& room) {
    EvictionManager::close(room);
    global_metrics.tombstones.fetch_sub(room.tombstones.size(), std::memory_order_relaxed);
    global_metrics.cold_file_bytes.fetch_sub(room.cold.file_bytes, std::memory_order_relaxed);
    global_metrics.cold_obsolete_bytes.fetch_sub(room.cold.obsolete_bytes, std::memory_order_relaxed);
    global_metrics.keys_in_ram.fetch_sub(room.keys.size(), std::memory_order_relaxed);
    room.charge(-static_cast<long long>(room.bytes));
    Remains remains{std::exchange(room.keys, {}), std::move(room.cold.index), std::exchange(room.tombstones, {})};
    room.cold = {};
    room.state = RoomState::Sleeping;
    active_rooms.fetch_sub(1);
    return remains;
}

bool Database::release(Remains& remains) {
    size_t left = 1024;
    for (; left > 0 && !remains.keys.empty(); --left) {
        const auto it = remains.keys.begin();
        record_pool.destroy(it->second);
        remains.keys.erase(it);
    }
    for (; left > 0 && !remains.cold.empty(); --left) remains.cold.erase(remains.cold.begin());
    for (; left > 0 && !remains.tombstones.empty(); --left) remains.tombstones.erase(remains.tombstones.begin());
    return left > 0;
}

const char* Database::wake_room(const std::string& name) {
    // SEC-5: numele devine nume de fisier ("room_" + name + ".bin")
    // ...si ajunge in loguri: fara caractere de control (linii false, secvente de terminal)
    if (name.empty() || name.size() > 200 || name.find('/') != std::string::npos ||
        std::ranges::any_of(name, [](const unsigned char ch) { return ch < 0x20 || ch == 0x7f; })) {
        return "-ERR invalid room name\r\n";
    }
    std::shared_ptr<Room> room = find_room(name, false);
    if (!room) {
        // SEC-7: un nume nou ramane in registru pentru totdeauna (redarea AOF nu trece pe aici)
        if (std::shared_lock lock(rooms_mutex); rooms.size() >= max_rooms_) return "-ERR too many rooms\r\n";
        room = find_room(name, true);
    }
    std::lock_guard lock(room->room_mutex);
    return activate(*room);
}

// ROOM name selecteaza (si trezeste) camera clientului; comenzile de administrare au
// prefixul "ROOM." ca nume precum LIST sa ramana camere valide
std::string Database::handle_room(const int client_fd, const std::vector<std::string>& args) {
    if (args.size() != 2) return "-ERR Wrong number of arguments for ROOM\r\n";
    if (const char* err = wake_room(args[1])) return err;
    set_client_room(client_fd, args[1]);
    return "+OK\r\n";
}

std::string Database::handle_room_admin(const std::string& command, const std::vector<std::string>& args) {
    if (command == "ROOMS") {
        std::shared_lock lock(rooms_mutex);
        std::string out = "*" + std::to_string(rooms.size()) + "\r\n";
        for (const auto& [name, room] : rooms) out += bulk_string(name);
        return out;
    }

    if (args.size() != 2) return "-ERR Wrong number of arguments for " + command + "\r\n";
    const std::string& name = args[1];

    if (command == "ROOM.WAKE") {
        const char* err = wake_room(name);
        return err ? err : "+OK\r\n";
    }

    const std::shared_ptr<Room> room = find_room(name, false);
    if (!room) return "-ERR no such room\r\n";

    if (command == "ROOM.HIBERNATE") {
        if (name == "default") return "-ERR the default room is pinned\r\n";
        std::lock_guard lock(room->room_mutex);
        if (room->imaging) return "-ERR checkpoint in progress, room stays active\r\n";
        return hibernate(*room) ? "+OK\r\n" : "-ERR snapshot failed, room stays active\r\n";
    }

    if (command == "ROOM.INFO") {
        // starea se citeste fara lock (nu asteptam dupa I/O-ul de snapshot);
        // cheile rezidente doar pentru camerele active, sub lock-ul lor
        RoomState state = room->state;
        size_t keys = 0;
        size_t bytes = 0;
        if (state == RoomState::Active) {
            std::lock_guard lock(room->room_mutex);
            state = room->state;
            keys = room->keys.size();
            bytes = room->bytes;
        }
        static constexpr const char* STATE_NAMES[] = {"sleeping", "loading", "active", "hibernating"};
        return map_header(4) + bulk_string("state") + bulk_string(STATE_NAMES[static_cast<int>(state)]) +
               bulk_string("last_access_ms") + ":" + std::to_string(room->last_access_time) + "\r\n" +
               bulk_string("keys") + ":" + std::to_string(keys) + "\r\n" +
               bulk_string("bytes") + ":" + std::to_string(bytes) + "\r\n";
    }

    return "-ERR unknown command\r\n";
}

// COMPACT: fiecare camera activa cu fisier cold; octetii recuperati in total
std::string Database::handle_compact() {
    if (saving_) return "-ERR checkpoint in progress, try again later\r\n"; // vezi Room::imaging
    long long total = 0;
    bool ok = true;
    std::shared_lock rooms_lock(rooms_mutex);
    for (const auto& [name, room] : rooms) {
        std::lock_guard room_lock(room->room_mutex);
        const long long reclaimed = EvictionManager::compact(*room, get_current_time_ms());
        if (reclaimed < 0) ok = false;
        else total += reclaimed;
    }
    return ok ? ":" + std::to_string(total) + "\r\n" : "-ERR compaction failed, previous cold file kept\r\n";
}

std::vector<std::string> Database::room_names() {
    std::shared_lock rooms_lock(rooms_mutex);
    std::vector<std::string> names;
    for (const auto& [name, room] : rooms) names.push_back(name);
    return names;
}

bool Database::idle(const Room& room) const {
    return room.state == RoomState::Active && room.name != "default" &&
           get_current_time_ms() - room.last_access_time > ROOM_IDLE_MS;
}

io::Job Database::hibernate_idle_rooms() {
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;
    for (;;) {
        co_await loop_.sleep(5s);
        std::vector<std::shared_ptr<Room>> candidates;
        {
            std::shared_lock rooms_lock(rooms_mutex);
            for (const auto& [name, room] : rooms) {
                if (idle(*room)) candidates.push_back(room);
            }
        }
        for (const std::shared_ptr<Room>& room : candidates) {
            if (checkpoint_) break;     // la tura urmatoare
            if (!idle(*room)) continue; // folosita sau adormita cat se salva alta
            room->state = RoomState::Hibernating;
            const std::optional<size_t> saved = co_await save_room(*room);
            if (!saved) {
                printf("Hibernare esuata pentru camera '%s': persistenta nereusita, camera ramane activa.\n",
                       room->name.c_str());
            }
            Remains remains;
            {
                std::lock_guard room_lock(room->room_mutex);
                if (room->state != RoomState::Hibernating) continue; // activate(): a venit o comanda
                if (!saved) {
                    room->state = RoomState::Active;
                    continue;
                }
                remains = put_to_sleep(*room);
            }
            for (bool released = false; !released;) {
                const std::chrono::nanoseconds slice = co_await loop_.yield();
                const auto start = Clock::now();
                do released = release(remains);
                while (!released && Clock::now() - start < slice);
            }
        }
    }
}
