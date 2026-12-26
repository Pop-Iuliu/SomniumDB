// Dispecerarea comenzilor, camera fiecarui client si accesul la inregistrari
// (lookup/insert/set_value/erase: singurele care schimba RAM-ul unei camere,
// cu room_mutex prins). Contractul de lock-uri: room.h.
#include "database.h"
#include "../server/metrics.h"
#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdio>
#include <unistd.h>

// SOMNIUM_CLOCK_OFFSET_MS muta ceasul: ceas controlabil pentru testele
// de expirare peste restart (timp "trecut" cat serverul era oprit)
long long Database::get_current_time_ms() const {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count() + clock_offset_ms_;
}

Database::Database(const Config& cfg, io::EventLoop& loop)
    : loop_(loop),
      local_node_id(cfg.node_id),
      peer_count_(cfg.peers.size()), // aceeasi lista ca replicatorul (REF-2)
      max_clock_offset_ms(cfg.max_clock_offset_ms),
      max_rooms_(cfg.max_rooms),
      clock_offset_ms_(cfg.clock_offset_ms),
      snapshot_delay_ms_(cfg.snapshot_delay_ms),
      aof(cfg),
      eviction(cfg) {
    start_time = std::chrono::steady_clock::now();

    // 1) camerele cu snapshot sunt inregistrate adormite; redarea sare ce acopera
    //    snapshot-ul, iar prima inregistrare de dupa el incarca totusi camera
    uint64_t covered_segment = 0;
    for (const auto& [name, covered] : SnapshotManager::list()) {
        find_room(name, true)->logged = covered;
        covered_segment = std::max(covered_segment, covered.segment);
    }
    clock_.observe(aof.recover([this](const AofRecord& rec, const LogPosition end) {
        this->replay_record(rec, end);
    }, covered_segment));

    // 2) append-ul merge intr-un segment nou, peste orice pozitie redata sau salvata
    const uint64_t clock = clock_.next(get_current_time_ms(), 0);
    const bool opened = aof.open_file(clock);
    if (!opened) fprintf(stderr, "AOF: deschiderea a esuat; scrierile sunt refuzate pana cand reuseste\n");

    // 3) dupa un AOF vechi (v1/v2) sau corupt, toata starea trece in snapshot-uri. Esecul opreste
    //    pornirea: segmentele de dupa un fisier corupt nu s-ar reda niciodata
    if (aof.needs_checkpoint()) {
        if (opened) checkpoint();
        while (checkpoint_) { // serverul nu asculta inca, deci bucla nu are clienti
            loop_.wait([] {}, true);
            loop_.slices();
        }
        if (aof.needs_checkpoint()) {
            fprintf(stderr, "AOF: checkpoint-ul de la pornire a esuat; pornirea e refuzata, jurnalul ramane neatins\n");
            fflush(stdout);
            _exit(1);
        }
    } else if (opened) {
        aof.release_segments(uncovered_segment()); // un crash inainte de stergeri
    }
    frontier_ = clock; // tot istoricul redat e deja in AOF
    aof.sync_loop(loop_);
}

Database::~Database() = default;

std::string Database::bulk_string(const std::string& payload) {
    std::string resp;
    resp.reserve(payload.length() + 32);
    resp += '$';
    resp += std::to_string(payload.length());
    resp += "\r\n";
    resp += payload;
    resp += "\r\n";
    return resp;
}

void Database::set_client_room(const int client_fd, const std::string& room_name) {
    std::lock_guard lock(client_mutex);
    client_rooms[client_fd] = room_name;
}

std::string Database::get_client_room(const int client_fd) {
    std::lock_guard lock(client_mutex);
    return client_rooms.try_emplace(client_fd, "default").first->second;
}

std::string Database::execute(const int client_fd, const std::vector<std::string>& args, const bool resp3) {
    if (args.empty()) return "";
    resp3_ = resp3;

    const std::string current_room = get_client_room(client_fd);
    std::string command = args[0];
    std::ranges::transform(command, command.begin(), ::toupper);

    // ROOM.<orice> e o singura familie (handle_room_admin isi alege subcomanda); o
    // comanda necunoscuta ruleaza in camera clientului si raspunde "unknown command"
    static const Command unknown{Command::Scope::Room, false,
                                 [](Database&, const Call&) -> std::string { return "-ERR unknown command\r\n"; }};
    const auto it = kCommands.find(command.starts_with("ROOM.") ? std::string("ROOM.") : command);
    const Command& cmd = it != kCommands.end() ? it->second : unknown;

    if (!cmd.pubsub) {
        // pe RESP3 mesajele push se disting de raspunsuri, deci orice comanda e permisa
        if (!resp3 && pubsub.is_subscribed(client_fd)) {
            return "-ERR Clientul este in mod SUBSCRIBE. Nu poti trimite comenzi de Database!\r\n";
        }
        total_commands.fetch_add(1, std::memory_order_relaxed);
    }

    const Call call{client_fd, command, args, current_room, nullptr};
    return cmd.scope == Command::Scope::Connection ? cmd.run(*this, call) : execute_in_room(cmd, call);
}

// REF-4: fiecare comanda, cu proprietatile ei langa nume. Numarul de argumente si
// textele de eroare raman in handler-e (decizia D4). Replay-ul AOF are dispecerarea
// lui (replay_record): aplica stare salvata, nu ruleaza comenzi.
const std::unordered_map<std::string, Database::Command> Database::kCommands = [] {
    using S = Command::Scope;
    return std::unordered_map<std::string, Command>{
        // Pub/Sub
        {"SUBSCRIBE", {S::Connection, true, [](Database& db, const Call& c) { return db.handle_subscribe(c.client_fd, c.args); }}},
        {"UNSUBSCRIBE", {S::Connection, true, [](Database& db, const Call& c) {
             return db.pubsub.unsubscribe(c.client_fd, {c.args.begin() + 1, c.args.end()}, db.resp3_); }}},
        {"PING", {S::Connection, true, [](Database& db, const Call& c) { return db.handle_ping(c.client_fd, c.args); }}},
        {"PUBLISH", {S::Connection, true, [](Database& db, const Call& c) -> std::string {
             return c.args.size() >= 3 ? db.pubsub.publish(c.args[1], c.args[2]) : "-ERR Wrong number of arguments for PUBLISH\r\n"; }}},

        // conexiunea si serverul, fara camera
        {"COMMAND", {S::Connection, false, [](Database&, const Call&) -> std::string { return "*0\r\n"; }}},
        {"ECHO", {S::Connection, false, [](Database&, const Call& c) -> std::string {
             return c.args.size() == 2 ? bulk_string(c.args[1]) : "-ERR Wrong number of arguments for ECHO\r\n"; }}},
        {"INFO", {S::Connection, false, [](Database& db, const Call&) { return db.handle_info(); }}}, // nu trezeste camera
        {"ROOM", {S::Connection, false, [](Database& db, const Call& c) { return db.handle_room(c.client_fd, c.args); }}},
        {"ROOMS", {S::Connection, false, [](Database& db, const Call& c) { return db.handle_room_admin(c.command, c.args); }}},
        {"ROOM.", {S::Connection, false, [](Database& db, const Call& c) { return db.handle_room_admin(c.command, c.args); }}},
        {"REPLFRONTIER", {S::Connection, false, [](Database& db, const Call& c) { return db.handle_replfrontier(c.args); }}},
        {"REWRITEAOF", {S::Connection, false, [](Database& db, const Call&) { return db.handle_rewriteaof(); }}},
        {"COMPACT", {S::Connection, false, [](Database& db, const Call&) { return db.handle_compact(); }}},

        // chei, in camera clientului
        {"GET", {S::Room, false, [](Database& db, const Call& c) { return db.handle_get(*c.room, c.args); }}},
        {"SET", {S::Write, false, [](Database& db, const Call& c) { return db.handle_set(c.room_name, *c.room, c.args); }}},
        {"DEL", {S::Write, false, [](Database& db, const Call& c) { return db.handle_del(c.room_name, *c.room, c.args); }}},
        {"CRDTMERGE", {S::Write, false, [](Database& db, const Call& c) { return db.handle_crdtmerge(c.room_name, *c.room, c.args); }}},
        {"CRDTDEL", {S::Write, false, [](Database& db, const Call& c) { return db.handle_crdtdel(c.room_name, *c.room, c.args); }}},
        {"MGET", {S::Room, false, [](Database& db, const Call& c) { return db.handle_mget(*c.room, c.args); }}},
        {"MSET", {S::Write, false, [](Database& db, const Call& c) { return db.handle_mset(c.room_name, *c.room, c.args); }}},
        {"EXISTS", {S::Room, false, [](Database& db, const Call& c) { return db.handle_exists(*c.room, c.args); }}},
        {"EXPIRE", {S::Write, false, [](Database& db, const Call& c) { return db.handle_expire(c.room_name, *c.room, c.args, 1000); }}},
        {"PEXPIRE", {S::Write, false, [](Database& db, const Call& c) { return db.handle_expire(c.room_name, *c.room, c.args, 1); }}},
        {"PERSIST", {S::Write, false, [](Database& db, const Call& c) { return db.handle_expire(c.room_name, *c.room, c.args, 0); }}},
        {"TTL", {S::Room, false, [](Database& db, const Call& c) { return db.handle_ttl(*c.room, c.args, false); }}},
        {"PTTL", {S::Room, false, [](Database& db, const Call& c) { return db.handle_ttl(*c.room, c.args, true); }}},
        {"SAVE", {S::Room, false, [](Database& db, const Call&) -> std::string { // nu confirmam o persistenta suspectata
             return db.aof.healthy() ? "+OK AOF is active and up to date\r\n" : "-ERR AOF write error, persistenta suspecta\r\n"; }}},
    };
}();

std::string Database::handle_subscribe(const int client_fd, const std::vector<std::string>& args) {
    if (args.size() < 2) return "-ERR Wrong number of arguments for SUBSCRIBE\r\n";
    std::string replies;
    for (size_t i = 1; i < args.size(); ++i) replies += pubsub.subscribe(client_fd, args[i], resp3_);
    return replies;
}

std::string Database::handle_ping(const int client_fd, const std::vector<std::string>& args) {
    if (args.size() > 2) return "-ERR Wrong number of arguments for PING\r\n";
    // in modul subscribe pe RESP2, ca Redis: raspuns sub forma de mesaj ["pong", payload]
    if (!resp3_ && pubsub.is_subscribed(client_fd)) {
        return "*2\r\n$4\r\npong\r\n" + bulk_string(args.size() == 2 ? args[1] : "");
    }
    return args.size() == 2 ? bulk_string(args[1]) : "+PONG\r\n";
}

Record* Database::lookup(Room& room, const std::string& key) {
    const long long now = get_current_time_ms();
    if (const auto it = room.keys.find(key); it != room.keys.end()) {
        if (!it->second->expired(now)) {
            global_metrics.cache_hits.fetch_add(1, std::memory_order_relaxed);
            return it->second;
        }
        erase(room, it);
        return nullptr;
    }

    global_metrics.cache_misses.fetch_add(1, std::memory_order_relaxed);
    Record* r = reload(room, key);
    if (r && r->expired(now)) {
        erase(room, room.keys.find(key));
        return nullptr;
    }
    return r;
}

Record* Database::reload(Room& room, const std::string& key) {
    std::optional<Record> cold = eviction.take(room, key);
    if (!cold) return nullptr;

    Record* r = record_pool.construct(std::move(*cold));
    room.keys.emplace(key, r);
    global_metrics.keys_in_ram.fetch_add(1, std::memory_order_relaxed);
    room.charge(static_cast<long long>(record_cost(key, *r)));
    return r;
}

Record* Database::insert(Room& room, const std::string& key) {
    Record* r = record_pool.construct();
    room.keys.emplace(key, r);
    global_metrics.keys_in_ram.fetch_add(1, std::memory_order_relaxed);
    room.charge(static_cast<long long>(record_cost(key, *r)));
    return r;
}

void Database::set_value(Room& room, Record* r, const std::string& value) {
    room.charge(static_cast<long long>(value.size()) - static_cast<long long>(r->value.size()));
    r->value = value;
}

void Database::erase(Room& room, const std::unordered_map<std::string, Record*>::iterator it) {
    room.charge(-static_cast<long long>(record_cost(it->first, *it->second)));
    global_metrics.keys_in_ram.fetch_sub(1, std::memory_order_relaxed);
    record_pool.destroy(it->second);
    room.keys.erase(it);
}

void Database::cleanup_client(const int client_fd) {
    pubsub.remove_client(client_fd);

    std::lock_guard lock(client_mutex);
    client_rooms.erase(client_fd);
}
