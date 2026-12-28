#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>
#include "../core/record.h"
#include "../core/pool_allocator.h"
#include "../core/room.h"
#include "../io/task.h"

namespace io { class EventLoop; class Pace; }

// Snapshot-ul unei camere e un checkpoint: spune pana unde acopera jurnalul, deci pornirea
// sare inregistrarile de dinainte si nu incarca o camera adormita. Format (v3), intregi
// little-endian pe 64 de biti unde nu scrie altfel:
//   "RSNP" | u32 versiune | segment | offset | watermark | generatia fisierului cold
//   | nr. inregistrari | nr. chei cold | nr. tombstone-uri | suma headerului
//   inregistrare: klen | key | vlen | value | expire_at | timestamp | u32 node_id
//   cheie cold:   klen | key | offset | lungime
//   tombstone:    klen | key | timestamp | u32 node_id
//   | suma de control a tuturor octetilor de dinainte (FNV-1a)
// O cheie poate aparea de mai multe ori (imaginea unui checkpoint, vezi SnapshotImage): conteaza
// ultima aparitie din fiecare lista, iar locul din cold storage inaintea celui din RAM.
// v2 ("RSNP" | u32 2 | nr. | inregistrari) si v1 (fara magic, inregistrari fara versiune)
// se citesc in continuare: nu acopera nimic din jurnal si nu au chei cold.
class SnapshotImage;

// Citirea formatului, bucata cu bucata: `data` e o fereastra din fisier, din care se scoate ce
// s-a citit. NeedMore: fereastra se termina in mijlocul unei intrari si ramane neatinsa.
class SnapshotReader {
public:
    enum class Status { Complete, NeedMore, Malformed, End };
    struct Entry {
        enum class Kind { Key, Cold, Tombstone } kind = Kind::Key;
        std::string key;
        Record record;       // Key; la Tombstone, doar versiunea
        ColdFile::Ref ref{}; // Cold
    };

    Status header(std::string_view& data); // intai, o singura data
    Status next(std::string_view& data, Entry* out);

    // din header; vechile formate (v1, v2) au doar inregistrari
    uint32_t version = 1;
    LogPosition covered;
    uint64_t watermark = 0, generation = 0;
    uint64_t keys = 0, cold = 0, tombstones = 0; // cate au ramas de citit
};

// SOLO-9: un snapshot citit in ferestre de 256 KB, dupa ce a fost verificat tot. Fisierul ramane
// deschis, deci un checkpoint care il inlocuieste nu schimba nimic.
class SnapshotStream {
public:
    explicit SnapshotStream(const std::string& room_name);
    ~SnapshotStream();
    SnapshotStream(const SnapshotStream&) = delete;

    io::Task<bool> verify(io::EventLoop& loop, io::Pace& pace); // intai; false = lipseste sau e corupt
    const SnapshotReader& header() const { return reader_; }
    SnapshotReader::Status next(SnapshotReader::Entry* out) { return reader_.next(window_, out); }
    // dupa NeedMore: prelungeste fereastra; false = capatul fisierului sau o eroare
    io::Task<bool> fill(io::EventLoop& loop);

private:
    io::Task<bool> rewind(io::EventLoop& loop); // la prima intrare

    int fd_ = -1;
    uint64_t size_ = 0, offset_ = 0; // cat din fisier e de citit, cat s-a citit
    std::string buf_;
    std::string_view window_;
    SnapshotReader reader_;
};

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

    // PER-10: checkpoint-ul unei camere active, prin ring: valorile cold pe disc (cold_fd,
    // -1 = niciuna), apoi snapshot-ul. false = snapshot-ul vechi ramane. Imaginea se
    // elibereaza pe masura ce se scrie. Argumentele traiesc pana la rezultat.
    static io::Task<bool> write_image(io::EventLoop& loop, const std::string& room_name, SnapshotImage& image,
                                      int cold_fd, int delay_ms);

    // pe loc, pentru ROOM.HIBERNATE: true = snapshot validat (write+fsync+close+rename)
    // Starea camerei o gestioneaza apelantul (Database), care a sincronizat deja fisierul
    // cold. delay_ms: intarziere de test inainte de scriere (SOMNIUM_SNAPSHOT_DELAY_MS).
    static bool hibernate_room(const Room& room, uint64_t watermark, int delay_ms);
};

// PER-11: imaginea unei camere active, copiata in felii intre comenzi, sub lock-ul ei. Pozitia
// din jurnal e cea de la inceput, deci tot ce s-a scris pe parcurs se reda peste ea. Cheile
// mutate intre timp intre RAM si cold storage se adauga cu add(). Incarcata, tine in RAM cel
// mult ce tinea camera la sfarsit, plus ce a expirat sau s-a sters pe parcurs.
class SnapshotImage {
public:
    explicit SnapshotImage(const LogPosition at) : at_(at) {}

    // copiaza inca o felie: cel mult 1024 de bucket-uri sau ~1 MB. true = camera e copiata toata
    bool step(const Room& room, uint64_t watermark);
    void add(const std::string& key, const Record& r);
    void add(const std::string& key, const ColdFile::Ref& ref);
    LogPosition position() const { return at_; }
    size_t size() const { return keys_.bytes + cold_.bytes + tombs_.bytes; }

private:
    friend class SnapshotManager;
    // bucati de ~1 MB: un singur tampon s-ar copia tot de fiecare data cand creste
    struct Section {
        std::vector<std::string> chunks;
        uint64_t count = 0;
        size_t bytes = 0;
        void add(const std::string& key, const auto& value);
    };
    bool walk(const auto& map, Section& out);

    LogPosition at_;
    std::string header_;
    Section keys_, cold_, tombs_;
    int phase_ = 0; // cheile din RAM, indexul cold, tombstone-urile
    size_t bucket_ = 0, buckets_ = 0;
};
