// Persistenta: replay-ul AOF la pornire si checkpoint-urile care il tin scurt (PER-10).
#include "database.h"
#include "../storage/fs_util.h"
#include <algorithm>
#include <cctype>
#include <climits>

bool Database::start_checkpoint() {
    if (!aof.rotate(clock_.next(get_current_time_ms(), 0))) return false;
    checkpoint();
    return true;
}

std::string Database::handle_rewriteaof() {
    if (checkpoint_) return "-ERR checkpoint already in progress\r\n";
    return start_checkpoint() ? "+Background checkpoint started\r\n" : "-ERR checkpoint failed, AOF kept\r\n";
}

uint64_t Database::uncovered_segment() {
    uint64_t oldest = UINT64_MAX;
    std::shared_lock rooms_lock(rooms_mutex);
    for (const auto& [name, room] : rooms) oldest = std::min(oldest, room->first_uncovered.load());
    return oldest;
}

void Database::checkpoint_if_due() {
    if (checkpoint_) return;
    if (aof.release_due()) aof.release_segments(uncovered_segment());
    if (aof.checkpoint_due()) start_checkpoint();
}

io::Job Database::checkpoint() {
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;
    checkpoint_ = true;
    bool ok = true;
    uint64_t bytes = 0;
    std::vector<std::shared_ptr<Room>> uncovered;
    {
        std::shared_lock rooms_lock(rooms_mutex);
        for (const auto& [name, room] : rooms) {
            if (room->state != RoomState::Sleeping && room->first_uncovered != UINT64_MAX) uncovered.push_back(room);
        }
    }
    if (uncovered.empty()) co_await loop_.yield(); // nimic nu se sterge in mijlocul comenzii care l-a pornit

    for (const std::shared_ptr<Room>& room : uncovered) {
        std::optional<SnapshotImage> image;
        bool opened = false;
        for (bool copied = false; !copied;) {
            const std::chrono::nanoseconds slice = co_await loop_.yield();
            std::unique_lock room_lock(room->room_mutex, std::try_to_lock);
            if (!room_lock) { // ocupata de watchdog (hibernare): bucla nu asteapta I/O
                co_await loop_.sleep(1ms);
                continue;
            }
            if (!image) {
                if (room->state == RoomState::Sleeping || room->first_uncovered == UINT64_MAX) break; // a hibernat intre timp
                // tot ce are camera in jurnal e deja in starea ei
                room->logged = aof.position();
                room->imaging = true;
                room->image = &image.emplace(room->logged);
            }
            // o felie prea scurta n-ar ajunge din urma o tabela care tot creste: copierea ei s-ar
            // relua la nesfarsit
            const auto start = Clock::now();
            do copied = image->step(*room, watermark_);
            while (!copied && Clock::now() - start < slice);
            if (copied) {
                room->image = nullptr;
                opened = EvictionManager::open(*room);
            }
        }
        if (!image) continue;

        bytes += image->size();
        bool saved = false;
        // descriptorul cold ramane deschis: camera nu hiberneaza si nu se compacteaza (imaging)
        if (opened) saved = co_await SnapshotManager::write_image(loop_, room->name, *image, room->cold.fd, snapshot_delay_ms_);

        std::lock_guard room_lock(room->room_mutex); // imaging: watchdog-ul il tine cel mult o felie
        room->imaging = false;
        if (!saved) {
            ok = false;
            continue;
        }
        EvictionManager::saved(*room);
        // scrierile de dupa imagine sunt cel mai devreme in segmentul ei
        room->first_uncovered = room->logged > image->position() ? image->position().segment : UINT64_MAX;
    }

    checkpoint_ = false;
    if (!ok) {
        printf("Checkpoint esuat; niciun segment AOF nu se sterge\n");
        co_return;
    }
    aof.checkpointed(bytes);
    aof.release_segments(uncovered_segment());
    printf("Checkpoint terminat (%llu octeti)\n", static_cast<unsigned long long>(bytes));
}

void Database::replay_record(const AofRecord& rec, const LogPosition end) {
    if (rec.args.empty()) return;

    // Recovery-ul trece peste bugetul de camere active: redarea nu are voie sa piarda mutatii.
    const std::shared_ptr<Room> room = find_room(rec.room, true);
    std::unique_lock room_lock(room->room_mutex);
    // camera adormita: snapshot-ul acopera inregistrarea, sau se incarca acum si mutatiile de
    // dupa el se aplica peste el, in ordinea istorica. Una ilizibila nu primeste nimic (D4)
    if ((room->state == RoomState::Sleeping && end <= room->logged) || activate(*room, true)) {
        clock_.observe(hlc::normalize(rec.timestamp_ms)); // scrierile locale depasesc istoricul si asa
        return;
    }
    room->logged = end;
    room->first_uncovered = std::min(room->first_uncovered.load(), end.segment);

    std::string command = rec.args[0];
    std::ranges::transform(command, command.begin(), ::toupper);
    apply_record(rec, command, *room);
    // STAB-1: bugetul (SOMNIUM_MAX_KEYS, SOMNIUM_MAXMEMORY) se respecta si in timpul redarii
    eviction.evict_despised_keys(*room, record_pool);
    room_lock.unlock();

    // redarea tine active toate camerele pe care le incarca: un singur fisier cold deschis,
    // altfel mii de camere peste buget ar epuiza descriptorii
    if (replayed_ && replayed_ != room) {
        std::lock_guard previous(replayed_->room_mutex);
        EvictionManager::close(*replayed_);
    }
    replayed_ = room;
}

void Database::apply_record(const AofRecord& rec, const std::string& command, Room& room) {
    // cheia din RAM sau din cold storage (redarea evicteaza si ea): o cheie e intr-un
    // singur loc, deci o stergere sau o expirare o gaseste oriunde ar fi
    const auto find = [&](const std::string& key) {
        const auto it = room.keys.find(key);
        return it != room.keys.end() ? it->second : reload(room, key);
    };

    // starea rezultata, aplicata verbatim: valoare, termen absolut si versiune
    const auto put = [&](const std::string& key, const std::string& value, const uint64_t ts, const uint64_t node) {
        Record* r = find(key);
        if (!r) r = insert(room, key);
        set_value(room, r, value);
        r->expire_at = rec.expire_at;
        r->timestamp_ms = hlc::normalize(ts);
        r->node_id = static_cast<uint32_t>(node);
        clear_tomb(room, key); // ca live: altfel snapshot-ul ar tine si valoarea, si DEL-ul vechi
        clock_.observe(r->timestamp_ms); // dupa restart, scrierile locale depasesc istoricul
    };

    // live, CRDTMERGE ajunge in AOF doar cand a convers, deci nu se re-evalueaza
    // nici el (live, o cheie expirata conteaza ca absenta; o comparatie la
    // replay ar putea da alt rezultat)
    const bool is_merge = command == "CRDTMERGE" && rec.args.size() >= 5;
    if (is_merge || (command == "SET" && rec.args.size() >= 3)) {
        uint64_t ts = rec.timestamp_ms;
        uint64_t node = rec.node_id;
        // formatele vechi nu au meta: versiunea merge-ului vine din argumente
        if (is_merge && (!fsutil::parse_u64(rec.args[3], &ts) || !fsutil::parse_u64(rec.args[4], &node) ||
                         node > UINT32_MAX)) {
            return;
        }
        put(rec.args[1], rec.args[2], ts, node);
        return;
    }

    // MSET: o singura inregistrare pentru toate perechile (atomica la crash)
    if (command == "MSET") {
        for (size_t i = 1; i + 1 < rec.args.size(); i += 2) {
            put(rec.args[i], rec.args[i + 1], rec.timestamp_ms, rec.node_id);
        }
        return;
    }

    // termenul absolut din meta, nu TTL-ul relativ din argumente: fara viata in plus
    if ((command == "EXPIRE" || command == "PEXPIRE" || command == "PERSIST") && rec.args.size() >= 2) {
        if (Record* r = find(rec.args[1])) r->expire_at = rec.expire_at;
        return;
    }

    if ((command == "DEL" && rec.args.size() >= 2) || (command == "CRDTDEL" && rec.args.size() >= 4)) {
        if (find(rec.args[1])) erase(room, room.keys.find(rec.args[1]));
        const Version v{hlc::normalize(rec.timestamp_ms), rec.node_id};
        set_tomb(room, rec.args[1], v);
        clock_.observe(v.ts);
        return;
    }

    // comenzi de citire sau necunoscute (AOF-uri foarte vechi): ignorate la replay
}
