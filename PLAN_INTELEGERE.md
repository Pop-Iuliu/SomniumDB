# Plan: cum să înțeleg complet SomniumDB

Scopul: să pot răspunde singur la întrebările Nataliei și să prezint proiectul lui Dani.
Fiecare pas se încheie cu **răspunsuri scrise de mine, cu cuvintele mele**, și cu fișierele în care am verificat fiecare afirmație.

Code review-ul (nivel medium, pe `src/`) a găsit 9 probleme. Le-am pus la pașii unde ajută la înțelegere, pentru că fiecare arată o noțiune „în acțiune”. Sunt marcate cu 🐞.

---

## Pasul 0 — Dicționarul noțiunilor (primul pas, obligatoriu)

Pentru fiecare noțiune vreau: definiția în 2–3 propoziții, o analogie, unde apare în SomniumDB (fișier) și de ce a fost aleasă.

| Domeniu | Noțiuni |
|---|---|
| **Sistem de operare și I/O** | syscall, file descriptor, socket, blocking vs non-blocking I/O, `select`/`epoll`, **`io_uring`** (submission/completion queue), event loop, `fork()`, **copy-on-write**, page cache, `fsync`/`fdatasync`, `pread`, `rename` atomic |
| **Concurență** | proces vs thread, race condition, **mutex**, **`shared_mutex`** (reader/writer lock), **lock ordering** și **deadlock**, `std::atomic`, memory ordering (pe scurt), **single-threaded vs multi-threaded**, **sharding** pe thread-uri, contention |
| **Memorie** | heap, `malloc`/`free`, fragmentare, **pool allocator**, `std::allocator_traits`, RAII, `shared_ptr` |
| **Protocol** | **RESP2 / RESP3**, comenzi inline, **pipelining**, push messages, `HELLO`, `AUTH` |
| **Persistență** | durabilitate, **AOF** (append-only file), **snapshot**, **AOF rewrite**, group commit, politicile `always`/`everysec`/`no`, **replay**, recovery O(dataset), **WAL** (write-ahead log), **checkpoint**, **command logging vs state logging** |
| **Memorie pe niveluri** | hot/cold data, **eviction**, LRU vs **LFU**, **Count-Min Sketch**, index în RAM, **compaction**, TTL / expirare |
| **Camere (rooms)** | partiție, **hibernare**, ciclul `sleeping → loading → active → hibernating`, buget de camere active, camera pinned `default` |
| **Sisteme distribuite** | replicare, leader vs multi-leader, **consistență eventuală**, **convergență**, **CRDT**, **LWW** (last-writer-wins), ceas fizic vs logic, **HLC** (Hybrid Logical Clock), **tombstone**, **frontier / watermark**, garbage collection a tombstone-urilor, **phi accrual failure detector**, teorema CAP |
| **Rețea și robustețe** | **backpressure**, **client lent**, limite de buffer, buget global de memorie, TLS, autentificare |
| **Calitate** | unit test, test de integrare, **sanitizers** (ASan, TSan, UBSan), **fuzzing**, CI |
| **Arhitectură** | **god class**, separation of concerns, modularizare, testare fără socket-uri (dependency injection), **tech debt** |
| **System design** | cele 5 întrebări: câți useri, read-heavy vs write-heavy, ce nu îți permiți să pierzi, ce latență îți permiți, cât costă |

**Livrabil:** `docs/00-notiuni.md`, cu fiecare noțiune explicată și legată de cod.

---

## Pasul 1 — Harta proiectului: drumul unei comenzi

- Ce face fiecare director: `main.cpp`, `src/core`, `src/net`, `src/storage`, `src/server`, `src/utils`.
- Urmăresc un `SET k v` de la socket până la răspuns: `main.cpp` (io_uring) → `net/connection.cpp` (buffer, parsare RESP din `core/resp.h`) → `Database::execute` (`core/database.cpp`, tabela `kCommands`) → `execute_in_room` (camera trezită și blocată) → `handle_set` (`core/commands.cpp`) → înregistrarea AOF (`storage/aof_manager.cpp`) → `flush_aof` (group commit) → răspunsul.
- La fel pentru un `GET` pe o cheie aflată în cold storage și pentru o scriere replicată.

**Livrabil:** o diagramă a fluxului și lista thread-urilor (comenzi, watchdog, sync AOF, câte un replicator pentru fiecare peer, metrics, copilul de rewrite).

---

## Pasul 2 — Modelul de concurență (critica principală a Nataliei)

Întrebarea ei: proiectul se descrie ca single-threaded, dar are `shared_mutex` pe registru, un mutex pe fiecare cameră, un mutex global, unul pe AOF și unul pe clienți. Plătim pentru ambele modele și nu primim garanțiile niciunuia.

- Inventarul complet: fiecare mutex/atomic → ce protejează → ce thread-uri îl ating (`database.h`, `room.h`, `aof_manager.h`, `watchdog.cpp`, `replicator.cpp`, `metrics.cpp`).
- De ce există lock-urile deși comenzile rulează pe un singur thread (watchdog-ul hibernează camere, `ROOM.INFO`, metrics, sync worker).
- Ce risc aduce `fork()` într-un proces cu mai multe thread-uri. 🐞 *Copilul de rewrite se poate bloca în `fprintf` dacă alt thread ținea lock-ul stdio în momentul fork-ului* (`persistence.cpp:107`).
- Cele două variante propuse de ea:
  - **A. Single-thread real:** watchdog-ul trimite task-uri în main loop și dispar lock-urile.
  - **B. Sharding pe camere** între thread-uri (fiecare thread deține camerele lui).
- Compar A și B după tech debt, performanță și complexitate, apoi aleg una și argumentez alegerea.

---

## Pasul 3 — Persistența: AOF, snapshot-uri, rewrite

- Cele 3 straturi care se suprapun: AOF (sursa de adevăr), snapshot-urile camerelor (cache hibernat), rewrite-ul cu `fork`. Ce invarianți le țin consistente.
- **Q1:** De ce o înregistrare AOF poartă **starea rezultată**, nu comanda? Ce am câștigat la replay și la replicare (determinism, fără timestamp-uri regenerate, idempotență)? Ce am pierdut (mărimea fișierului, înregistrări mai lungi pentru comenzi mici)?
- Costul de restart O(dataset): de ce un set de date mai mare decât RAM-ul nu e practic.
- **Checkpoint + WAL:** ce sunt și cum ar înlocui modelul actual.
- 🐞 *După restart urmat de rewrite, o cheie poate fi ștearsă: replay-ul nu șterge tombstone-ul vechi* (`persistence.cpp:161`). Este un exemplu de cod „nu mă atinge”.

---

## Pasul 4 — Camerele (rooms)

- **Q2:** Ce problemă rezolvă bugetul de 3 camere active (RAM limitat, multi-tenant)? De ce ordinea lock-urilor e registru, apoi cameră (evitarea deadlock-ului)? Ce am face dacă un client ar cere două camere în aceeași comandă (ordine canonică a lock-urilor, refuz, sau nu se suportă)?
- Ciclul de viață al unei camere în `rooms.cpp` și `room.h`.
- 🐞 *O cameră se poate trezi goală dacă snapshot-ul nu se poate citi, iar datele se pierd la următorul rewrite* (`rooms.cpp:35`).
- Legătura cu „selling point-ul”: hibernarea pe camere ca avantaj de cost.

---

## Pasul 5 — Cold storage și evacuarea

- **Q3:** Cum se alege ce se evacuează (LFU aproximativ cu Count-Min Sketch, `SOMNIUM_MAX_KEYS`, `SOMNIUM_MAXMEMORY`)?
- Indexul exact `(room, key)`, invariantul „o cheie e fie în RAM, fie pe disc”, compactarea, pauzele clienților.
- 🐞 *O eroare de citire din `cold.bin` încalcă acest invariant și readuce o valoare veche* (`eviction_manager.cpp:191`).

---

## Pasul 6 — Clienții lenți și limitele

- **Q4:** Cum arată un client lent pentru server? De ce limite pe buffere (128 MB input, 32 MB output)? De ce deconectare la depășire? De ce un buget global (`SOMNIUM_MAX_CLIENT_BUFFERS`)?
- Unde e codul: `net/connection.cpp` și `main.cpp`.
- 🐞 *Mesajele Pub/Sub ajung la clienții RESP3 în format RESP2* (`pubsub.cpp:89`). Exemplu de problemă de protocol.

---

## Pasul 7 — Replicarea și CRDT

- **Q5:** Ce garanții de consistență oferă replicarea (eventuală, LWW pe `(HLC, nod)`)? Ce înseamnă „converge” aici? Ce se întâmplă cu o ștergere și o scriere concurentă (tombstone versionat, câștigă versiunea mai mare)?
- HLC (`hlc.h`), `CRDTMERGE`, `CRDTDEL`, `REPLFRONTIER`, watermark-ul și colectarea tombstone-urilor (`crdt.cpp`, `replicator.cpp`).
- 🐞 Cele mai instructive bug-uri sunt aici:
  - `REPLFRONTIER` e trimis chiar dacă merge-urile din batch au eșuat, așa că scrierile se pierd definitiv (`replicator.cpp:336`).
  - Dacă `ROOM` eșuează pe peer, merge-urile ajung în camera greșită (`replicator.cpp:290`).
  - Un `REPLFRONTIER` de la un nod necunoscut colectează tombstone-urile prea devreme și readuce chei șterse (`crdt.cpp:300`).
  - Un `CRDTMERGE` cu 5 argumente păstrează TTL-ul vechi (`crdt.cpp:370`).

---

## Pasul 8 — Structura: god class și împărțirea

- De ce `Database` e o god class (execuție, camere, persistență, CRDT, rewrite) și de ce `main.cpp` ține bucla și globalele ei.
- Propunerea Nataliei: **engine** (keyspace și camere), **persistență**, **replicare**, **rețea**. Engine-ul ar trebui să poată fi testat fără socket-uri.
- Schițez interfețele dintre module și ce s-ar muta unde. Leg asta de alegerea din Pasul 2.

---

## Pasul 9 — Testare și CI

- Ce acoperă suitele Python (`tests/s*_test.py`), testele C++ și fuzzerele (`fuzz_resp.cpp`, `fuzz_commands.cpp`).
- Ce prind ASan, TSan și UBSan. De ce fuzzing pe parserul RESP.
- Ce teste ar fi prins bug-urile de mai sus (teste de engine fără rețea → Pasul 8).

---

## Pasul 10 — System design și poziționare

- Răspund la cele 5 întrebări pentru SomniumDB: câți useri, read-heavy sau write-heavy, ce nu ne permitem să pierdem, ce latență acceptăm, cât costă.
- Unde se poate „tăia” (ex.: compactarea sau sync-ul off-hours) și unde nu (latența unui `GET`).
- Mesajul pentru Dani: nu „Redis mai bun și mai ieftin”, ci **„o replică Redis care merge bine pentru un cohort mic, la preț mai bun”**, cu hibernarea pe camere ca argument principal.

---

## Pasul 11 — Ce am tăiat și ce aș schimba (Q6)

- Ce n-am implementat intenționat și de ce (ex.: cluster/sharding între noduri, tipuri de date complexe, consistență puternică, scripting).
- Dacă aș avea încă un semestru: prioritizez dintre modelul de concurență (P2), checkpoint + WAL (P3), spargerea god class-ului (P8) și repararea bug-urilor de replicare (P7).

---

## Pasul 12 — Pregătirea discuției cu Dani

- O pagină cu răspunsurile scurte la toate cele 6 întrebări ale Nataliei.
- Diagrama arhitecturii, pitch-ul de 2 minute, limitele asumate și roadmap-ul.
