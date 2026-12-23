#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include "../config.h"
#include "../core/record.h"
#include "aof_files.h"

// O mutatie persistata: comanda tintita intr-o camera plus starea REZULTATA.
// Meta-informatia (expirare absoluta, timestamp CRDT, nod) calatoreste cu
// inregistrarea, ca replay-ul sa reproduca mutatia originala si nu sa o
// reexecute (altfel SET-urile redate si-ar regenera timestampuri noi si ar
// rasturna ordinea de convergenta CRDT fata de nodurile remote).
struct AofRecord {
    std::string room;
    std::vector<std::string> args; // [CMD, ...argumente]
    long long expire_at = 0;
    uint64_t timestamp_ms = 0;
    uint32_t node_id = 1;
};

// Jurnalul e un sir de segmente (aof_files.h). Fiecare incepe cu headerul v4:
//   ["SOMNIUM-AOF", "4", ceasul HLC de la creare]
// urmat de inregistrari [room, CMD, args..., "SOMNIUM-META", expire_at, timestamp_ms, node_id]
// Numele camerei e intotdeauna primul token: o camera numita "SET" nu poate
// fi confundata cu un marker de format (ghicirea per-inregistrare din vechiul
// cod era ambigua exact in cazul asta).
// Formate vechi, doar in appendonly.aof (segmentul 0):
//   v3: ["SOMNIUM-AOF", "3"], cu aceleasi inregistrari; se citeste ca atare
//   v2: [room, CMD, args...] (fara meta; vechiul format cu prefix de camera)
//   v1: [CMD, args...]       (fara camera -> se redate in "default"); dupa v1 si v2 urmeaza un checkpoint la pornire
class AOFManager {
public:
    // Politica de durabilitate (SOMNIUM_AOF_SYNC):
    //   always   - fdatasync dupa fiecare comanda, inainte de ack (durabilitate maxima, lent)
    //   everysec - fdatasync pe un thread dedicat, la intervalul tinta
    //              SOMNIUM_AOF_SYNC_INTERVAL_MS (implicit 1000). Nu e o fereastra
    //              stricta de o secunda: daca fdatasync depaseste intervalul, pierderea
    //              posibila creste si overrun-ul apare in metrici
    //   no       - niciodata explicit; doar page cache (pierdere la pana de curent)
    using SyncPolicy = AofSync;

    explicit AOFManager(const Config& cfg);
    ~AOFManager();

    // Reda istoricul prin callback: baza cea mai noua, apoi segmentele de dupa ea.
    // Coada incompleta a ultimului segment (crash in mijlocul unei comenzi) e trunchiata
    // la ultimul offset valid. Oriunde altundeva e coruptie, ca orice inregistrare
    // invalida: starea redata pana acolo se salveaza in snapshot-uri (needs_checkpoint()), iar
    // fisierele neredate raman ca .corrupt.<ts> doar daca reuseste. Un fisier care nu
    // poate fi citit sau un segment lipsa opresc procesul, cu toate fisierele neatinse.
    // Intoarce cel mai mare ceas din headere (0 = niciunul).
    // Callback-ul primeste si capatul inregistrarii in jurnal; pentru cele dintr-o baza, kInBase.
    // covered_segment: cel mai mare segment numit de un snapshot. Un jurnal care se opreste
    // inaintea lui e vechi si opreste procesul; unul disparut continua numerotarea de dupa el,
    // altfel snapshot-urile ar parea ca acopera inregistrarile noi.
    uint64_t recover(const std::function<void(const AofRecord&, LogPosition)>& replay, uint64_t covered_segment);
    // O baza (scrisa de PER-6..9) tine starea de la crearea ei. Un snapshot v3 prezent e fie al
    // unei camere adormite atunci (aceeasi stare), fie mai nou: cele active erau sterse. Deci orice pozitie
    // salvata acopera baza, iar {} (v1, v2) nu.
    static constexpr LogPosition kInBase{0, 1};

    // capatul ultimei inregistrari adaugate. Doar thread-ul de comenzi. Un lot nescris mutat
    // de o rotatie in segmentul urmator ajunge dupa ea: se reda inca o data, fara efect
    LogPosition position() const { return {segment_, size_.load(std::memory_order_relaxed) + pending_.size()}; }

    // Deschide un segment nou la fiecare pornire: dupa o pana de curent, cel vechi se poate
    // termina inaintea unei pozitii deja salvate, iar inregistrarile noi nu au voie sa o reia.
    bool open_file(uint64_t clock);

    // Mutatia rezultata intra in bufferul de group commit; flush() o scrie in fisier.
    // false = AOF-ul nu primeste scrieri (replay) sau scrierea
    // a esuat (lotul asteapta in pending_, vezi writable()).
    bool append(const std::string& room_name, const std::vector<std::string>& args,
                long long expire_at, uint64_t timestamp_ms, uint32_t node_id);

    // Group commit (ca aof_buf din Redis): tot ce s-a adunat de la ultimul flush pleaca
    // intr-un singur write(), cu un singur fdatasync sub `always`. Apelantul il cheama
    // inainte sa trimita raspunsurile, deci niciun ack nu pleaca inaintea scrierii.
    // Un write() esuat pastreaza lotul in pending_, iar urmatorul flush il reincearca; sub
    // `always` opreste procesul, ca niciun ack sa nu plece.
    bool flush();

    // STAB-4 (D1): false = ultima scriere a esuat si lotul ei inca nu a ajuns in fisier, sau un
    // fdatasync a esuat (sync_lost()).
    // Fiecare apel il reincearca; cat ramane false, comenzile de scriere se refuza
    // inainte sa schimbe RAM-ul. Doar thread-ul de comenzi. Intre doua flush-uri ale
    // buclei lotul se reincearca o singura data: un pipeline de scrieri refuzate nu
    // il rescrie la fiecare comanda.
    bool writable() {
        if (sync_lost()) return false;
        if (fd_ >= 0) return true;
        if (retried_) return false;
        const bool ok = flush();
        retried_ = true;
        return ok;
    }

    // PER-10: un checkpoint incepe cu un segment nou, deci tot ce e in cele vechi intra in
    // snapshot-urile de dupa. Orice incercare reia numaratoarea de la checkpoint_due().
    bool rotate(uint64_t clock);
    // toate camerele sunt salvate, in `bytes` octeti
    void checkpointed(uint64_t bytes);
    // o inregistrare, adaugata la capatul lui `out` (fara copii intermediare)
    static void encode(std::string& out, const std::string& room, const std::vector<std::string>& args,
                       long long expire_at, uint64_t timestamp_ms, uint32_t node_id);
    // true daca s-a redat un format vechi (v1/v2) sau un fisier corupt: starea trebuie salvata toata
    bool needs_checkpoint() const { return needs_checkpoint_; }

    // checkpoint automat: jurnalul de la ultima incercare a trecut de SOMNIUM_AOF_REWRITE_MIN_BYTES
    // (implicit 64 MB) si de marimea ultimului checkpoint, deci scrisul in plus e cel mult dublu
    // sau, dupa un fdatasync esuat, cel mult o incercare pe secunda
    bool checkpoint_due() const {
        if (sync_lost()) return std::chrono::steady_clock::now() >= next_save_;
        return since_checkpoint_ >= rewrite_min_ && since_checkpoint_ >= checkpoint_bytes_;
    }

    // PER-9: cel mai vechi segment de care un peer mai are nevoie (UINT64_MAX = niciunul), scris
    // de replicator. 0 la pornire, cat pozitiile peer-ilor nu sunt inca citite
    std::atomic<uint64_t> peers_need;
    // PER-10: sterge, de la cel mai vechi, segmentele de dinaintea lui `uncovered` (tot ce tin e in
    // snapshot-uri) si pe cele inlocuite de o baza, in afara celor pe care le mai asteapta un peer
    // (pana la backlog_). Dupa un jurnal corupt sau vechi, doar daca totul e acoperit.
    void release_segments(uint64_t uncovered);
    // un peer a primit intre timp segmente pastrate pentru el
    bool release_due() const { return oldest_kept_ < peers_need.load(std::memory_order_relaxed); }

    bool healthy() const { return healthy_ && !sync_lost(); }
    SyncPolicy policy() const { return sync_policy_; }
    const char* policy_name() const;

private:
    int fd_ = -1;          // segmentul curent; -1 = de deschis la urmatorul flush
    uint64_t segment_ = 0; // ultimul segment de pe disc; 0 = doar appendonly.aof sau nimic
    bool opened_ = false;  // segment_ e creat de acest proces (altfel urmeaza segment_ + 1)
    uint64_t clock_ = 0;   // headerul primului segment, daca se creeaza abia la o reincercare
    std::string pending_;  // inregistrari codate, inca nescrise (group commit)
    SyncPolicy sync_policy_;
    std::mutex mutex_;
    std::condition_variable sync_cv_;
    std::thread sync_thread_;
    bool sync_stop_ = false;
    // generatia creste la fiecare inlocuire a fd-ului. O sincronizare pornita pe
    // generatia veche nu are voie sa marcheze generatia noua ca durabila.
    uint64_t generation_ = 0;
    uint64_t synced_ = 0; // prefixul durabil al generatiei curente
    long long last_sync_epoch_ms_ = 0;
    long long sync_interval_ms_;
    int sync_delay_ms_; // SOMNIUM_AOF_SYNC_DELAY_MS: intarziere de test in fdatasync
    std::chrono::steady_clock::time_point next_attempt_{};
    std::atomic<bool> healthy_{true}; // citit fara mutex de thread-ul de comenzi
    // Dupa un fdatasync esuat, Linux poate sa fi aruncat paginile murdare, iar urmatorul reuseste
    // fara ele. Datele mai sunt in RAM: un checkpoint reusit, inceput dupa esec, le salveaza.
    std::atomic<uint64_t> failed_syncs_{0};
    uint64_t rotated_failures_ = 0; // failed_syncs_ la inceputul ultimului checkpoint
    uint64_t saved_failures_ = 0;   // cele acoperite de un checkpoint reusit
    std::chrono::steady_clock::time_point next_save_{};
    bool sync_lost() const { return failed_syncs_ != saved_failures_; }
    bool retried_ = false; // writable() a reincercat deja lotul de la ultimul flush
    bool failure_logged_ = false; // eroarea curenta e deja in log (report_locked)
    bool needs_checkpoint_ = false;
    std::vector<std::string> corrupt_; // fisierele neredate de recovery: release_segments le pastreaza
    std::atomic<uint64_t> size_{0}; // octetii buni ai segmentului curent
    uint64_t closed_bytes_ = 0;     // fisierele de dinaintea segmentului curent
    uint64_t since_checkpoint_ = 0; // octeti de la ultima incercare de checkpoint
    uint64_t checkpoint_bytes_ = 0; // marimea ultimului checkpoint reusit
    uint64_t rewrite_min_; // SOMNIUM_AOF_REWRITE_MIN_BYTES
    uint64_t backlog_;     // SOMNIUM_REPL_BACKLOG_BYTES

    uint64_t total_bytes() const { return closed_bytes_ + size_.load(std::memory_order_relaxed); }
    void publish_sizes() const;
    void publish_sync_locked() const; // presupune mutex_ prins
    bool replaying_ = true;

    static long long now_ms();
    bool sync_fd_delayed(int fd) const;
    bool sync_locked(int fd); // fdatasync sub mutex; doar always si pornirea
    void note_append_wait(std::chrono::steady_clock::time_point start) const;
    void bump_generation_locked();
    void sync_worker();
    void stop_sync_worker();
    bool open_locked();  // deschide fd_; presupune mutex_ prins
    bool next_segment_locked(uint64_t clock); // presupune mutex_ prins
    uint64_t oldest_kept_ = UINT64_MAX; // primul segment pastrat pentru un peer; UINT64_MAX = niciunul
    void report_locked(const char* what); // logheaza eroarea, o data pana la o scriere reusita
};
