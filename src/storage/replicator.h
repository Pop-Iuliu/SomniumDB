#pragma once

#include <atomic>
#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <openssl/ssl.h>
#include "../config.h"
#include "../core/record.h"
#include "aof_files.h"

// S10 "koreish": replicare CRDT in caravane. Thread-uri proprii (I/O-ul de retea
// nu are voie sa intarzie fsync-ul AOF) citeste AOF-ul local de la
// un offset salvat per peer si trimite inregistrarile scrise pe acest nod ca un
// singur batch pipeline de CRDTMERGE, cu ROOM unde camera se schimba.
//
// CRDTMERGE e comutativ si idempotent, deci livrarea at-least-once ajunge: fara
// protocol de ordonare. Inregistrarile primite de la alti noduri poarta nodul
// lor in meta si nu se mai trimit mai departe (nimic nu se intoarce in ecou).
// Pozitia (fisier, offset) avanseaza doar pana la ultima inregistrare confirmata.
// Un segment terminat duce la urmatorul, deci un checkpoint nu retrimite nimic, iar
// segmentele de care un peer mai are nevoie se pastreaza pana la SOMNIUM_REPL_BACKLOG_BYTES.
// PER-9: un peer nou, sau al carui segment a disparut, primeste intai camerele din snapshot-uri
// (cu cheile cold si tombstone-urile), apoi jurnalul de la cel mai vechi fisier ramas. Fisierul
// acela se fixeaza primul, deci orice scriere e intr-un snapshot sau in jurnalul de dupa el.
//
// Se replica scrierile (SET, MSET, CRDTMERGE; EXPIRE/PERSIST se logheaza ca SET
// versionat) si stergerile (DEL, CRDTDEL ca CRDTDEL). Dupa un batch care a ajuns
// la capatul AOF-ului pleaca REPLFRONTIER node F: toate scrierile locale <= F
// sunt livrate, deci peer-ul poate uita tombstone-urile mai vechi (S13).
//
// Indulgent (Guerraoui, PODC 2000): siguranta (convergenta) nu depinde deloc de
// detectia defectelor, fiindca merge-urile sunt idempotente. O suspiciune falsa
// costa doar intarziere, deci fiecare peer are thread-ul lui (un peer inaccesibil
// nu le blocheaza pe celelalte), connect marginit in timp, backoff exponential la
// esec si un heartbeat (REPLFRONTIER) la fiecare caravana, din care se calculeaza phi.
class Replicator {
public:
    // din cfg: SOMNIUM_NODE_ID, SOMNIUM_PASSWORD si SOMNIUM_PEERS; frontier e
    // versiunea pana la care toate scrierile locale sunt deja in AOF (Database);
    // needed e segmentul cel mai vechi pe care il mai citim (AOFManager::peers_need);
    // tls e contextul serverului (SEC-16), nullptr = replicare in text clar
    Replicator(const std::atomic<uint64_t>& frontier, std::atomic<uint64_t>& needed, const Config& cfg, SSL_CTX* tls);
    ~Replicator();

    void start(); // nu face nimic fara peers

private:
    struct Peer {
        std::string host;
        std::string port;
        std::string state_file; // "fisier offset", ca restartul sa reia de unde a ramas
        int fd = -1;
        SSL* ssl = nullptr; // SEC-16: sesiunea TLS peste fd, cand clusterul are TLS
        std::optional<AofFile> file; // nullopt: de la inceputul jurnalului
        int log = -1; // tine pe disc cel mult un fisier sters, pana il termina peer-ul
        uint64_t offset = 0;
        std::vector<std::string> unsent; // resincronizare: camerele inca netrimise din snapshot
        std::unordered_map<std::string, LogPosition> sent; // cele trimise, si pana unde acopera jurnalul
        std::string room; // camera selectata pe conexiune ("" = necunoscuta)
        std::deque<double> intervals; // ultimele intervale intre heartbeat-uri (ms)
        long long last_beat_ms = 0;
        uint64_t lag = 0; // octeti din jurnal inca neconfirmati
    };

    uint32_t node_id_;
    std::string password_; // SOMNIUM_PASSWORD, aceeasi pe toate nodurile
    SSL_CTX* tls_; // certificatul clusterului, acelasi pe toate nodurile
    const std::atomic<uint64_t>& frontier_;
    std::atomic<uint64_t>& needed_;
    std::vector<Peer> peers_;
    std::vector<std::atomic<uint64_t>> needs_; // per peer; needed_ e minimul lor
    std::atomic<bool> running_{false};
    std::vector<std::thread> workers_;

    bool open_log(Peer& peer); // deschide fisierul pozitiei, daca nu e deschis
    static void move_to(Peer& peer, AofFile file); // la inceputul altui fisier
    bool resync(Peer& peer); // de la inceput: snapshot-urile, apoi jurnalul ramas
    bool ship_room(Peer& peer); // o camera din peer.unsent; true = peer-ul a raspuns
    bool ship(Peer& peer); // true = peer-ul a raspuns (heartbeat)
    bool secure(Peer& peer);
    bool authenticate(Peer& peer);
    static void disconnect(Peer& peer);
    void beat(Peer& peer);
    void publish(const Peer& peer);
    // ROOM, apoi comenzile, doar daca e acceptat; false = conexiune pierduta
    bool deliver_to(Peer& peer, const std::string& room, const std::string& out, size_t expected, size_t* acked);
    bool select_room(Peer& peer, const std::string& room); // peer.room == room daca e acceptat
    bool deliver(Peer& peer, const std::string& out, size_t expected, size_t* acked);
    static void save(const Peer& peer);
};
