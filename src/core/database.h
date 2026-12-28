#pragma once

#include <string>
#include <unordered_map>
#include <vector>
#include <chrono>
#include <mutex>
#include <shared_mutex>
#include <memory>
#include <atomic>
#include <functional>
#include "pubsub.h"
#include "pool_allocator.h"
#include "../storage/aof_manager.h"
#include "../storage/eviction_manager.h"
#include "../storage/snapshot_manager.h"
#include "record.h"
#include "../config.h"
#include "room.h"
#include "hlc.h"
#include "../io/event_loop.h"

class Database {
private:
    // shared_ptr ca o comanda in curs sa poata supravietuii hibernarii
    std::unordered_map<std::string, std::shared_ptr<Room>> rooms;
    std::unordered_map<int, std::string> client_rooms;

    std::chrono::steady_clock::time_point start_time;
    std::atomic<long long> total_commands{0};

    std::shared_mutex rooms_mutex; // protejeaza rooms hashmap (contractul complet: room.h)
    std::mutex client_mutex;       // protejeaza client_rooms si accesul global (non-room)
    std::atomic<size_t> active_rooms{0}; // camere care nu sunt Sleeping

    static constexpr size_t MAX_ACTIVE_ROOMS = 3;
    static constexpr const char* ROOMS_FULL =
        "-ERR ROOMS FULL: active room budget reached, ROOM.HIBERNATE one or wait\r\n";
    static constexpr const char* SNAPSHOT_UNREADABLE = "-ERR room snapshot unreadable\r\n";
    static constexpr const char* MISCONF =
        "-MISCONF Errors writing to the AOF file, write commands are refused until it can be written\r\n";
    static constexpr long long ROOM_IDLE_MS = 10000;
    io::EventLoop& loop_;
    uint32_t local_node_id;     // SOMNIUM_NODE_ID: versiunea CRDT a scrierilor locale
    hlc::Clock clock_;          // versiunile scrierilor locale (thread-ul de comenzi)

    std::unordered_map<uint32_t, uint64_t> frontiers_; // nod -> "toate scrierile mele <= F au ajuns"
    std::atomic<uint64_t> watermark_{0}; // S13: sub el, tombstone-urile (room.h) se uita
    size_t peer_count_;                                // intrarile valide din SOMNIUM_PEERS
    std::atomic<uint64_t> frontier_{0};                // frontiera locala, citita de replicator
    long long max_clock_offset_ms; // SOMNIUM_MAX_CLOCK_OFFSET_MS
    uint64_t max_rooms_;           // SEC-7: SOMNIUM_MAX_ROOMS, marimea registrului
    long long clock_offset_ms_;    // SOMNIUM_CLOCK_OFFSET_MS (teste), vezi get_current_time_ms()
    int snapshot_delay_ms_;        // SOMNIUM_SNAPSHOT_DELAY_MS (teste), la fiecare hibernare

    PubSubManager pubsub;
    PoolAllocator<Record, 1024> record_pool;

    AOFManager aof;
    EvictionManager eviction;

    // nullptr doar daca camera nu exista si create == false
    std::shared_ptr<Room> find_room(const std::string& name, bool create);

    // ambele presupun room_mutex prins. activate: nullptr = camera activa, altfel
    // eroarea RESP (buget plin, snapshot ilizibil). La recovery bugetul nu conteaza, iar
    // o camera cu snapshot ilizibil ramane refuzata pana la restart (Room::unreadable).
    // hibernate: false = snapshot esuat, camera ramane activa si citibila.
    const char* activate(Room& room, bool recovery = false);
    bool hibernate(Room& room);
    // dupa un snapshot reusit: camera doarme pe loc, iar ce tinea in RAM se elibereaza in bucati
    struct Remains {
        decltype(Room::keys) keys;
        decltype(ColdFile::index) cold;
        decltype(Room::tombstones) tombstones;
    };
    Remains put_to_sleep(Room& room); // presupune room_mutex prins
    bool release(Remains& remains);   // cel mult 1024 de intrari; false = au mai ramas
    std::shared_ptr<Room> replayed_; // camera ultimei inregistrari redate, vezi replay_record
    // creeaza la nevoie si activeaza, luand singur lock-ul camerei;
    // nullptr = camera e activa, altfel raspunsul de eroare
    const char* wake_room(const std::string& name);

    // REF-4: tabela comenzilor (database.cpp). Ce primeste o comanda:
    struct Call {
        int client_fd;
        const std::string& command; // numele, cu majuscule
        const std::vector<std::string>& args;
        const std::string& room_name; // camera clientului
        Room* room;                   // doar pentru Scope::Room/Write: activa, cu room_mutex prins
    };
    struct Command {
        // Connection: fara camera. Room: in camera clientului, trezita si lock-uita de execute_in_room().
        // Write: ca Room, dar schimba date; refuzata cu -MISCONF cat AOF-ul nu poate fi scris (STAB-4)
        enum class Scope { Connection, Room, Write } scope;
        // Pub/Sub: permisa pe RESP2 in modul subscribe si nenumarata in "Comenzi procesate"
        bool pubsub;
        std::string (*run)(Database&, const Call&);
    };
    static const std::unordered_map<std::string, Command> kCommands;

    // ruleaza o comanda Scope::Room sau Write: camera trezita, room_mutex prins, evictare dupa
    std::string execute_in_room(const Command& cmd, const Call& call);

    // replay verbatim al unei mutatii persistate: aplica starea rezultata
    // (valoare, expirare, versiune CRDT) asa cum a fost serializata, fara sa
    // regenereze timestampuri sau sa re-evalueze comanda
    // PER-8: o inregistrare pe care snapshot-ul camerei adormite o acopera se sare
    void replay_record(const AofRecord& rec, LogPosition end);
    void apply_record(const AofRecord& rec, const std::string& command, Room& room); // room_mutex prins

    // PER-10: un checkpoint trece pe un segment nou, apoi salveaza pe rand camerele active cu
    // scrieri neacoperite: imaginea in memorie, in felii (PER-11), apoi scrierea ei prin ring. La
    // sfarsit se sterg segmentele de care nu mai are nevoie nimeni. O camera care nu s-a putut
    // salva nu sterge nimic, iar jurnalul ei ramane.
    bool start_checkpoint();
    io::Job checkpoint();         // de dupa trecerea pe segmentul nou
    uint64_t uncovered_segment(); // cel mai vechi segment cu scrieri neacoperite
    bool checkpoint_ = false;     // in curs; doar thread-ul de comenzi
    // imaginea unei camere active, apoi snapshot-ul ei, cu comenzile mergand intre timp. O singura
    // camera odata (saving_), ca o singura imagine sa stea in RAM. Intoarce octetii; nullopt = esec
    io::Task<std::optional<size_t>> save_room(Room& room);
    bool saving_ = false;
    bool idle(const Room& room) const;
    bool expire_some(Room& room, size_t& bucket); // 1024 de bucket-uri; true = camera e gata

    // cheia logica: RAM, apoi cold storage (reincarcata in RAM); cheile expirate
    // conteaza ca absente. nullptr = cheia nu exista.
    Record* lookup(Room& room, const std::string& key);
    // muta cheia din cold storage in RAM, fara verificarea expirarii; nullptr = nu e acolo
    Record* reload(Room& room, const std::string& key);
    // versiunea unei scrieri primite: parsare stricta, format HLC, garda de viitor;
    // intoarce eroarea RESP sau "" la succes
    std::string incoming_version(const std::string& ts_arg, const std::string& node_arg, Version* out);
    // o scriere primita pierde fata de inregistrare, de tombstone, sau e sub watermark
    bool stale(const Room& room, const std::string& key, const Record* r, const Version& v) const;
    static uint64_t tomb_ts(const Room& room, const std::string& key); // 0 = fara tombstone
    void set_tomb(Room& room, const std::string& key, const Version& v);
    static void clear_tomb(Room& room, const std::string& key);
    void collect_tombstones();

    // singurele locuri care schimba continutul RAM al unei camere, ca numarul
    // de chei si octetii rezidenti sa nu poata diverge (presupun room_mutex prins)
    Record* insert(Room& room, const std::string& key); // goala; apelantul o completeaza
    void set_value(Room& room, Record* r, const std::string& value);
    void erase(Room& room, std::unordered_map<std::string, Record*>::iterator it);

    std::string handle_get(Room& room, const std::vector<std::string>& args);
    std::string handle_set(const std::string& room_name, Room& room, const std::vector<std::string>& args);
    std::string handle_mset(const std::string& room_name, Room& room, const std::vector<std::string>& args);
    std::string handle_mget(Room& room, const std::vector<std::string>& args);
    std::string handle_exists(Room& room, const std::vector<std::string>& args);
    std::string handle_expire(const std::string& room_name, Room& room, const std::vector<std::string>& args,
                              long long scale);
    std::string handle_ttl(Room& room, const std::vector<std::string>& args, bool millis);
    std::string handle_del(const std::string& room_name, Room& room, const std::vector<std::string>& args);
    std::string handle_crdtdel(const std::string& room_name, Room& room, const std::vector<std::string>& args);
    std::string handle_crdtmerge(const std::string& room_name, Room& room, const std::vector<std::string>& args);
    std::string handle_info();
    std::string handle_compact();
    std::string handle_rewriteaof();
    std::string handle_room_admin(const std::string& command, const std::vector<std::string>& args);
    std::string handle_room(int client_fd, const std::vector<std::string>& args);
    std::string handle_subscribe(int client_fd, const std::vector<std::string>& args);
    std::string handle_ping(int client_fd, const std::vector<std::string>& args);
    std::string handle_replfrontier(const std::vector<std::string>& args);

    static std::string bulk_string(const std::string& payload);
    long long get_current_time_ms() const; // ceasul de perete, plus SOMNIUM_CLOCK_OFFSET_MS

    // protocolul clientului a carui comanda ruleaza acum; il citesc doar
    // raspunsurile care difera intre RESP2 si RESP3 (thread-ul de comenzi)
    bool resp3_ = false;
    std::string nil() const { return resp3_ ? "_\r\n" : "$-1\r\n"; }
    std::string map_header(const size_t pairs) const {
        return resp3_ ? "%" + std::to_string(pairs) + "\r\n" : "*" + std::to_string(2 * pairs) + "\r\n";
    }

public:
    // capul de output al unui client autentificat: un raspuns mai mare l-ar deconecta oricum
    static constexpr size_t MAX_REPLY = 32ull * 1024 * 1024;

    Database(const Config& cfg, io::EventLoop& loop);
    ~Database();

    void set_client_room(int client_fd, const std::string& room_name);
    std::string get_client_room(int client_fd);

    // livrarea mesajelor Pub/Sub prin coada de output a serverului
    void set_message_sink(std::function<void(int, const std::string&)> fn) {
        pubsub.set_message_sink(std::move(fn));
    }

    // resp3: protocolul negociat de conexiune prin HELLO (tinut de server)
    std::string execute(int client_fd, const std::vector<std::string>& args, bool resp3 = false);

    // scrie in AOF mutatiile executate de la ultimul apel (group commit); cine trimite
    // raspunsuri il cheama inaintea lor
    void flush_aof() { aof.flush(); }

    // versiunea pana la care toate scrierile locale sunt deja in AOF (pentru REPLFRONTIER)
    const std::atomic<uint64_t>& replication_frontier() const { return frontier_; }
    std::atomic<uint64_t>& replication_needed() { return aof.peers_need; }
    std::vector<std::string> room_names();

    // porneste un checkpoint cand jurnalul a crescut destul; bucla de evenimente il cheama
    // intre comenzi, dupa flush_aof()
    void checkpoint_if_due();

    // SOLO-7: la fiecare 5 s adoarme camerele nefolosite de ROOM_IDLE_MS. main() o porneste o data
    io::Job hibernate_idle_rooms();
    // la fiecare 5 s scoate din RAM cheile expirate pe care nu le citeste nimeni; la fel, din main()
    io::Job expire_keys();
    void cleanup_client(int client_fd);
};
