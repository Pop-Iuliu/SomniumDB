// Persistenta: replay-ul AOF la pornire si checkpoint-urile care il tin scurt (PER-10).
#include "database.h"
#include "../storage/fs_util.h"
#include <algorithm>
#include <cctype>
#include <climits>

bool Database::start_checkpoint() {
    if (!aof.rotate(clock_.next(get_current_time_ms(), 0))) return false;
    queue_uncovered();
    return true;
}

std::string Database::handle_rewriteaof() {
    if (checkpoint_) return "-ERR checkpoint already in progress\r\n";
    return start_checkpoint() ? "+Background checkpoint started\r\n" : "-ERR checkpoint failed, AOF kept\r\n";
}

void Database::queue_uncovered() {
    checkpoint_ = true;
    checkpoint_failed_ = false;
    checkpoint_bytes_ = 0;
    std::shared_lock rooms_lock(rooms_mutex);
    for (const auto& [name, room] : rooms) {
        if (room->state != RoomState::Sleeping && room->first_uncovered != UINT64_MAX) to_image_.push_back(room);
    }
}

uint64_t Database::uncovered_segment() {
    uint64_t oldest = UINT64_MAX;
    std::shared_lock rooms_lock(rooms_mutex);
    for (const auto& [name, room] : rooms) oldest = std::min(oldest, room->first_uncovered.load());
    return oldest;
}

// ponytail: toata camera intr-o singura pauza; in felii (PER-11) daca pauza masurata trece de 10 ms
void Database::image_room(const std::shared_ptr<Room>& room) {
    if (!EvictionManager::open(*room)) {
        checkpoint_failed_ = true;
        return;
    }
    // tot ce are camera in jurnal e deja in starea ei
    image_position_ = room->logged = aof.position();
    room->imaging = true;
    imaged_ = room;
    std::string image = SnapshotManager::image(*room, watermark_);
    checkpoint_bytes_ += image.size();
    // descriptorul cold ramane deschis: camera nu hiberneaza si nu se compacteaza (imaging)
    image_written_ = std::async(std::launch::async, [name = room->name, image = std::move(image),
                                                     fd = room->cold.fd, delay = snapshot_delay_ms_] {
        return SnapshotManager::write_image(name, image, fd, delay);
    });
}

void Database::finish_image() {
    const bool ok = image_written_.get();
    const std::shared_ptr<Room> room = std::move(imaged_);
    std::lock_guard room_lock(room->room_mutex);
    room->imaging = false;
    if (!ok) {
        checkpoint_failed_ = true;
        return;
    }
    EvictionManager::saved(*room);
    // scrierile de dupa imagine sunt cel mai devreme in segmentul ei
    room->first_uncovered = room->logged > image_position_ ? image_position_.segment : UINT64_MAX;
}

void Database::checkpoint_step(const bool wait) {
    if (!checkpoint_) {
        if (aof.release_due()) aof.release_segments(uncovered_segment());
        if (!aof.checkpoint_due() || !start_checkpoint()) return;
    }
    if (image_written_.valid()) {
        if (!wait && image_written_.wait_for(std::chrono::seconds(0)) != std::future_status::ready) return;
        finish_image();
    }
    while (!to_image_.empty()) {
        const std::shared_ptr<Room> room = to_image_.back();
        // ocupata de watchdog (hibernare): bucla nu asteapta I/O, reincearca la pasul urmator
        const std::unique_lock room_lock(room->room_mutex, std::try_to_lock);
        if (!room_lock) return;
        to_image_.pop_back();
        if (room->state == RoomState::Sleeping || room->first_uncovered == UINT64_MAX) continue; // a hibernat intre timp
        image_room(room);
        if (image_written_.valid()) return;
    }
    checkpoint_ = false;
    if (checkpoint_failed_) {
        printf("Checkpoint esuat; niciun segment AOF nu se sterge\n");
        return;
    }
    aof.checkpointed(checkpoint_bytes_);
    aof.release_segments(uncovered_segment());
    printf("Checkpoint terminat (%llu octeti)\n", static_cast<unsigned long long>(checkpoint_bytes_));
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
