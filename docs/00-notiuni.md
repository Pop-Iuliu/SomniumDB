# Pasul 0 — Dicționarul noțiunilor din SomniumDB

Fiecare noțiune are aceeași structură:

- **Ce e**: definiția.
- **Analogie**: unde ajută.
- **În SomniumDB**: unde apare în cod.
- **De ce contează**: legătura cu întrebările Nataliei.

Ordinea merge de jos în sus: întâi sistemul de operare, apoi concurența, memoria, protocolul, persistența, camerele, distribuția și, la final, arhitectura. Fiecare secțiune folosește noțiuni din secțiunile de dinainte.

> 🎯 La finalul fiecărei secțiuni e un **test de autoverificare**. Dacă nu poți răspunde din cap, recitește secțiunea.

---

## 1. Sistemul de operare și I/O

### 1.1 Syscall (apel de sistem)
- **Ce e:** cererea pe care un program o face kernelului: „citește din fișier”, „trimite pe rețea”, „creează un proces”. Procesorul trece din *user mode* în *kernel mode* și înapoi.
- **Analogie:** ghișeul de la bancă. Nu intri în seif singur, ceri funcționarului. Fiecare drum la ghișeu durează.
- **În SomniumDB:** `send()`, `SSL_read()`, `write()`, `fdatasync()`, `fork()`, `pread()`.
- **De ce contează:** la peste 100.000 de operații pe secundă, numărul de syscall-uri pe comandă devine costul dominant. De aici vine interesul pentru `io_uring`.

### 1.2 File descriptor (fd)
- **Ce e:** un număr întreg prin care procesul se referă la ceva deschis: fișier, socket, pipe, eventfd.
- **În SomniumDB:** fiecare client e identificat prin `fd`-ul lui (`net::Client::fd`, `client_rooms` din `database.h` e `fd → nume cameră`).
- **De ce contează:** limita de fd-uri a procesului (`ulimit -n`) limitează câți clienți pot fi conectați. `SOMNIUM_MAXCLIENTS` ridică automat limita soft.

### 1.3 Socket
- **Ce e:** capătul unei conexiuni de rețea, văzut de program ca un fd. Serverul are un socket de *listen* și câte unul pentru fiecare client acceptat.
- **În SomniumDB:** `g_server_fd` în `main.cpp`, cu portul 6379 implicit (`REDIS_PORT`).

### 1.4 I/O blocant vs non-blocant
- **Ce e:** un `read()` **blocant** oprește thread-ul până vin date. Unul **non-blocant** se întoarce imediat cu `EAGAIN` dacă nu sunt date.
- **Analogie:** blocant înseamnă să stai lângă cuptor până e gata pâinea. Non-blocant înseamnă să te uiți în cuptor, să vezi că nu e gata și să faci altceva.
- **În SomniumDB:** clienții sunt acceptați cu `SOCK_NONBLOCK` (`main.cpp:134`).
- **De ce contează:** un singur thread poate servi mii de clienți doar dacă nu se blochează niciodată pe unul dintre ei.

### 1.5 `select` / `epoll`
- **Ce e:** mecanisme prin care întrebi kernelul care dintre fd-urile tale sunt gata de citit sau scris. `epoll` e varianta scalabilă pe Linux și e ceea ce folosește Redis.
- **De ce contează:** e alternativa „clasică” față de care proiectul se compară.

### 1.6 `io_uring`
- **Ce e:** interfață Linux (din kernelul 5.1) cu **două cozi circulare partajate** între program și kernel:
  - **SQ (Submission Queue):** programul pune cereri (SQE-uri).
  - **CQ (Completion Queue):** kernelul pune rezultatele (CQE-uri).

  Multe cereri pleacă printr-un singur syscall (`io_uring_submit`), iar rezultatele se citesc direct din memorie.
- **Analogie:** în loc să mergi la ghișeu pentru fiecare formular, lași un teanc într-o cutie și iei răspunsurile din altă cutie.
- **În SomniumDB:** `main.cpp:305` (`io_uring_queue_init`), `io_uring_submit_and_wait_timeout` în bucla principală. Pentru clienți se folosește **`io_uring_prep_poll_add`** (`main.cpp:115`). Ring-ul anunță doar *că* socket-ul e gata, iar citirea și scrierea efectivă se fac apoi cu `SSL_read` / `send` (`net/connection.cpp`).
- ⚠️ **Nuanță importantă pentru discuție:** README-ul spune că io_uring „elimină complet overhead-ul syscall-urilor”. În realitate e folosit ca un `epoll` mai eficient: notificarea vine prin ring, dar citirile și scrierile rămân syscall-uri. E bine să știi asta înainte să te întrebe cineva.

### 1.7 Event loop (bucla de evenimente)
- **Ce e:** un ciclu infinit care așteaptă evenimente (client nou, date venite, socket gata de scris) și le tratează pe rând, fără să se blocheze.
- **În SomniumDB:** bucla din `main.cpp`, în jurul liniei 340. Toate comenzile clienților se execută pe acest **thread de comenzi**.
- **De ce contează:** e baza afirmației „suntem single-threaded”. Vezi 2.8.

### 1.8 `eventfd`
- **Ce e:** un fd care e doar un contor. Un thread scrie în el ca să „trezească” alt thread care așteaptă pe acel fd.
- **În SomniumDB:** `g_eventfd` (`main.cpp:281`) trezește bucla ca să „pompeze” inputul rămas în buffer.

### 1.9 `fork()` și copy-on-write (COW)
- **Ce e:** `fork()` creează un proces copil care e o copie a părintelui. Kernelul nu copiază memoria imediat. Paginile sunt **partajate** și se copiază doar când unul dintre procese scrie în ele (**copy-on-write**). Copilul vede deci un **instantaneu înghețat** al memoriei din momentul fork-ului.
- **Analogie:** faci o poză întregii biblioteci. Bibliotecarul (părintele) poate muta cărți în continuare, iar tu (copilul) copiezi liniștit din poză.
- **În SomniumDB:** `REWRITEAOF` (`core/persistence.cpp:92`). Copilul scrie starea curentă într-un AOF nou, iar părintele servește clienții mai departe. Exact așa face și Redis (`BGREWRITEAOF`).
- **Capcană:** după `fork()`, în copil există **doar thread-ul care a apelat fork**. Dacă alt thread ținea un mutex în acel moment (de exemplu lock-ul intern al lui `printf`), mutexul rămâne blocat pentru totdeauna în copil. De aceea codul spune: „copilul nu ia niciun lock” (`persistence.cpp:2–3`). Natalia a numit asta „riscurile pe fork”. 🐞 Review-ul a găsit un loc unde copilul tot poate ajunge la `fprintf`.

### 1.10 Page cache, `fsync` / `fdatasync`
- **Ce e:** un `write()` pune datele în **page cache**, adică în RAM-ul kernelului, nu pe disc. Dacă pică curentul, se pierd. `fsync`/`fdatasync` forțează scrierea pe disc. `fdatasync` sare peste metadatele neesențiale (de exemplu ora modificării), deci e mai rapid.
- **În SomniumDB:** `aof_manager.cpp:184`. Politica e `SOMNIUM_AOF_SYNC` (vezi 5.6).
- **De ce contează:** e prețul durabilității. Un `fdatasync` poate dura milisecunde, deci de ordin de 1000 de ori mai mult decât un `GET`.

### 1.11 `pread` / `pwrite`
- **Ce e:** citire sau scriere la un **offset dat** în fișier, fără să muți „cursorul” fișierului.
- **În SomniumDB:** cold storage citește exact o înregistrare din `cold.bin` cu `pread` (`eviction_manager.cpp`).

### 1.12 `rename` atomic
- **Ce e:** pe același sistem de fișiere, `rename(tmp, final)` e atomic: alt proces vede fie fișierul vechi, fie pe cel nou, niciodată unul pe jumătate.
- **În SomniumDB:** snapshot-urile camerelor și AOF-ul rescris se scriu întâi într-un fișier temporar, apoi se fac `fsync` și `rename` (`storage/fs_util.h`).
- **De ce contează:** un crash în mijlocul scrierii nu poate lăsa un fișier corupt în locul celui bun.

> 🎯 **Test:** De ce `io_uring` + `poll_add` + `send` nu înseamnă „zero syscall-uri”? Ce vede copilul după `fork()` dacă părintele modifică o cheie imediat după? De ce `write()` singur nu garantează durabilitatea?

---

## 2. Concurență

### 2.1 Proces vs thread
- **Ce e:** un **proces** are memoria lui separată. **Thread-urile** aceluiași proces împart aceeași memorie.
- **În SomniumDB:** un proces cu mai multe thread-uri. Copilul de rewrite e un proces separat.

**Thread-urile existente:**

| Thread | Unde | Ce face |
|---|---|---|
| Thread-ul de comenzi (main loop) | `main.cpp` | Rețea, toate comenzile, AOF append |
| Watchdog | `server/watchdog.cpp` | La ~5 s: `clean_expired_keys()` și `hibernate_inactive_rooms()` |
| Sync AOF | `aof_manager.cpp:73` | `fdatasync` periodic sub `everysec` |
| Replicator (câte unul pe peer) | `replicator.cpp` | Citește AOF-ul și îl trimite peer-ului |
| Metrics | `metrics.cpp:191` | Server HTTP Prometheus pe portul 9090 |
| *Copilul de rewrite* (proces) | `persistence.cpp:92` | Scrie instantaneul AOF |

### 2.2 Race condition (condiție de cursă)
- **Ce e:** două thread-uri ating aceleași date în același timp, cel puțin unul scrie, iar rezultatul depinde de cine ajunge primul.
- **Exemplu:** thread-ul de comenzi scrie în camera X în timp ce watchdog-ul hibernează camera X și îi salvează cheile. Fără protecție, snapshot-ul ar putea conține jumătate de scriere.

### 2.3 Mutex
- **Ce e:** un lacăt (*mutual exclusion*). Un singur thread îl poate ține la un moment dat, ceilalți așteaptă.
- **În SomniumDB:** `Room::room_mutex` (`room.h`), `AOFManager::mutex_`, `client_mutex`, `peers_mutex` în metrics, `pool_mutex` în pool allocator.

### 2.4 `std::shared_mutex` (reader/writer lock)
- **Ce e:** un lacăt cu două moduri. **Shared** permite mai mulți cititori simultan. **Exclusive** lasă un singur scriitor, fără cititori.
- **În SomniumDB:** `rooms_mutex` protejează **registrul camerelor** (hashmap-ul `nume → Room`). Căutarea unei camere ia lock shared, iar crearea unei camere noi ia lock exclusive.

### 2.5 Lock ordering și deadlock
- **Ce e:** un **deadlock** apare când thread-ul A ține lacătul 1 și așteaptă 2, iar B ține 2 și așteaptă 1. Ambele așteaptă la nesfârșit. Soluția clasică e o **ordine globală**: toată lumea ia lacătele în aceeași ordine.
- **Analogie:** doi oameni care vor să treacă pe aceeași ușă și își spun la nesfârșit „după dumneavoastră”.
- **În SomniumDB:** contractul din `room.h`: **„rooms_mutex înaintea room_mutex, niciodată invers”**. La rewrite, toate camerele se blochează într-o ordine fixă (`persistence.cpp:90`).
- **De ce contează:** e exact întrebarea Nataliei „de ce ordinea registru, apoi cameră?” și „ce faceți dacă o comandă cere două camere?” (răspuns la Pasul 4).

### 2.6 `std::atomic`
- **Ce e:** o variabilă pe care hardware-ul o citește sau o modifică indivizibil, fără mutex. Funcționează pentru tipuri simple (numere, bool, enum).
- **În SomniumDB:** `Room::state` și `Room::last_access_time` sunt atomice, ca watchdog-ul și `ROOM.INFO` să le citească **fără să aștepte** după I/O-ul unui snapshot. Toate contoarele din `metrics.h` sunt atomice, la fel `frontier_`, `active_rooms` și `healthy_` din AOF.

### 2.7 Memory ordering (pe scurt)
- **Ce e:** procesorul și compilatorul pot reordona operațiile. `memory_order_relaxed` garantează doar atomicitatea, nu ordinea față de alte variabile. E suficient pentru contoare de statistică.
- **În SomniumDB:** `fetch_add(..., memory_order_relaxed)` în `Room::charge`. Nu trebuie să știi mai mult decât atât pentru discuție.

### 2.8 Single-threaded vs multi-threaded
- **Single-threaded (modelul Redis):** un singur thread execută toate comenzile, deci **nu e nevoie de lacăte pe date**. Fiecare comandă e automat atomică. Limita: folosești un singur nucleu de CPU, iar o comandă lentă îi blochează pe toți.
- **Multi-threaded:** mai multe nuclee lucrează în paralel, dar ai nevoie de sincronizare (lacăte, atomice), cu cost și risc de bug-uri.
- **În SomniumDB:** comenzile rulează pe un singur thread, **dar** watchdog-ul, sync-ul, replicatorul și metrics rulează pe alte thread-uri și ating aceleași structuri. De aceea există lacătele.
- **Critica Nataliei, pe înțelesul tău:** plătești costul lacătelor (complexitate, risc de deadlock, probleme la fork) fără câștigul paralelismului, pentru că tot un singur thread execută comenzile. Și nici nu ai simplitatea modelului pur single-threaded.

### 2.9 Sharding pe thread-uri
- **Ce e:** împarți datele în bucăți (shard-uri), iar fiecare bucată aparține **exclusiv** unui thread. Thread-urile nu împart date, deci nu au nevoie de lacăte între ele. Paralelismul vine din faptul că bucăți diferite se procesează simultan. Exemple: KeyDB, Dragonfly, ScyllaDB (modelul „shared-nothing”).
- **Pentru SomniumDB:** camerele sunt un candidat natural de shard, fiecare cameră aparținând unui thread.

### 2.10 Contention
- **Ce e:** cât timp pierd thread-urile așteptând la același lacăt.
- **În SomniumDB:** metricile `aof_append_lock_wait_us` și `aof_append_lock_waits_slow` măsoară exact asta pentru mutexul AOF.

### 2.11 „Postează în main loop” (message passing)
- **Ce e:** în loc ca thread-ul B să atingă direct datele thread-ului A, B îi trimite lui A un mesaj sau un task („hibernează camera X”), iar A îl execută între două comenzi. Datele au astfel un singur proprietar.
- **De ce contează:** e varianta A propusă de Natalia. Watchdog-ul ar trimite task-uri prin `eventfd` sau o coadă, iar lacătele de pe camere ar dispărea.

> 🎯 **Test:** Numește 3 thread-uri care ating camerele și ce face fiecare. De ce `Room::state` e atomic, deși există `room_mutex`? Ce înseamnă „plătiți pentru ambele modele”?

---

## 3. Memorie

### 3.1 Heap, `malloc`/`free`
- **Ce e:** memoria alocată dinamic, la cerere. `malloc` caută un loc liber, iar `free` îl eliberează.

### 3.2 Fragmentare
- **Ce e:** după multe alocări și eliberări de mărimi diferite, memoria liberă ajunge împărțită în bucăți mici, nefolosibile. Ai memorie liberă în total, dar nu un bloc continuu suficient de mare.
- **Analogie:** o parcare cu multe locuri libere, dar câte unul, despărțite. Un autobuz nu are unde să parcheze.

### 3.3 Pool allocator
- **Ce e:** prealoci un bloc mare împărțit în sloturi **de aceeași mărime** și ții o listă a sloturilor libere (*free list*). Alocarea și eliberarea înseamnă să scoți sau să pui un slot în listă, adică O(1), fără fragmentare.
- **În SomniumDB:** `core/pool_allocator.h`, blocuri de 1024 de `Record`. Un `union Node` e fie spațiu pentru un `Record`, fie pointerul `next` din lista liberă. Folosit ca `PoolAllocator<Record, 1024> record_pool` în `Database`.
- **Nuanță:** doar structura `Record` vine din pool. Șirurile din interior (`std::string value`) și nodurile din `unordered_map` folosesc tot heap-ul normal.

### 3.4 `std::allocator_traits` (allocator compliant)
- **Ce e:** interfața standard pe care un alocator trebuie să o respecte ca să poată fi folosit de containerele STL.

### 3.5 RAII și `shared_ptr`
- **RAII:** resursa (memorie, lacăt, fișier) e legată de durata de viață a unui obiect. Când obiectul iese din scope, resursa se eliberează automat (de exemplu `std::unique_lock` deblochează singur).
- **`shared_ptr`:** pointer cu numărare de referințe. Obiectul se șterge când dispare ultimul pointer.
- **În SomniumDB:** camerele sunt `shared_ptr<Room>`, ca o comandă în curs să rămână validă chiar dacă watchdog-ul hibernează camera în paralel (`database.h`: „shared_ptr ca o comandă în curs să poată supraviețui hibernării”). Camerele nu se șterg niciodată din registru.

> 🎯 **Test:** Ce problemă rezolvă pool allocator-ul și ce **nu** rezolvă (gândește-te la `std::string value`)?

---

## 4. Protocolul

### 4.1 RESP2 / RESP3
- **Ce e:** **RE**dis **S**erialization **P**rotocol, formatul text-binar prin care clienții vorbesc cu Redis. Fiecare valoare începe cu un caracter de tip:
  - `+OK\r\n`: string simplu
  - `-ERR ...\r\n`: eroare
  - `:5\r\n`: întreg
  - `$3\r\nfoo\r\n`: bulk string
  - `*2\r\n...`: array
  - `$-1\r\n`: null în RESP2

  **RESP3** adaugă tipuri: `_\r\n` (null), `%` (map) și `>` (**push**, mesaje trimise de server fără să fie cerute).
- **În SomniumDB:** parserul e în `core/resp.h`. `nil()` și `map_header()` din `database.h` aleg formatul după protocolul clientului. Datorită compatibilității RESP, `redis-cli` și `redis-benchmark` funcționează fără modificări.
- 🐞 Review-ul a găsit că mesajele Pub/Sub publicate pleacă mereu ca `*3` (RESP2), chiar și la clienții RESP3, care ar trebui să primească `>3`.

### 4.2 Comenzi inline
- **Ce e:** o comandă scrisă ca text simplu pe o linie (`SET a 1`), de exemplu din `telnet`.

### 4.3 Pipelining
- **Ce e:** clientul trimite mai multe comenzi fără să aștepte răspunsul fiecăreia, iar serverul le răspunde în ordine.
- **Analogie:** comanzi tot meniul deodată, nu fel cu fel.
- **În SomniumDB:** replicatorul trimite batch-uri pipeline-uite (`ROOM x`, `CRDTMERGE ...`, `CRDTMERGE ...`, `REPLFRONTIER ...`). 🐞 Două bug-uri de replicare vin exact de aici: dacă o comandă din mijlocul pipeline-ului eșuează, cele de după ei tot se execută.

### 4.4 `HELLO` și `AUTH`
- `HELLO 3` negociază RESP3 (și poate autentifica). `AUTH parolă` autentifică conexiunea când `SOMNIUM_PASSWORD` e setat. Implementarea e în `net/auth.cpp`.

### 4.5 Pub/Sub
- **Ce e:** publish/subscribe. Clienții se abonează la canale (`SUBSCRIBE`), iar un `PUBLISH` livrează mesajul tuturor abonaților. Nimic nu se persistă: cine nu e conectat, pierde mesajul.
- **În SomniumDB:** `core/pubsub.cpp`.

> 🎯 **Test:** Ce problemă apare dacă un client pipeline-uiește `ROOM b` și `SET k v`, iar `ROOM b` eșuează?

---

## 5. Persistență

### 5.1 Durabilitate
- **Ce e:** odată ce serverul a răspuns „OK” la o scriere, scrierea supraviețuiește unui crash. În ACID e litera „D”.

### 5.2 AOF (Append-Only File)
- **Ce e:** un fișier în care fiecare modificare se **adaugă la final**. Nu se modifică niciodată la mijloc. La pornire, fișierul se citește de la cap la coadă și reconstruiește starea.
- **În SomniumDB:** `appendonly.aof`, format v3 (`aof_manager.h`):

  ```
  [room, CMD, args..., "SOMNIUM-META", expire_at, timestamp_ms, node_id]
  ```

  Camera e mereu primul token.
- **De ce contează:** AOF-ul e **sursa de adevăr**. Tot restul (snapshot-uri, cold storage) se poate reconstrui din el.

### 5.3 Command logging vs state logging ⭐
- **Command logging:** scrii **comanda** așa cum a venit, de exemplu `INCR x` sau `SET k v EX 10`. La replay o re-execuți. Problemă: rezultatul depinde de momentul execuției. `EX 10` înseamnă „10 secunde de **acum**”, iar un timestamp CRDT ar fi generat din nou.
- **State logging:** scrii **starea rezultată**: „k = v, expiră la ora absolută T, versiunea (ts, nod)”. La replay doar **aplici** starea, fără să re-evaluezi nimic.
- **În SomniumDB:** **state logging** (`AofRecord` în `aof_manager.h`, `replay_record` în `database.h`). Comentariul spune motivul: altfel „SET-urile redate și-ar regenera timestamp-uri noi și ar răsturna ordinea de convergență CRDT”.
- **De ce contează:** e prima întrebare a Nataliei și decizia pe care a lăudat-o: „cea mai bună decizie din design”. Răspunsul complet e la Pasul 3.

### 5.4 Replay și recovery
- **Replay:** citești log-ul și aplici fiecare înregistrare în ordine.
- **Recovery:** procesul de pornire după crash. La SomniumDB: o coadă incompletă (crash în mijlocul unei scrieri) se **trunchiază**. O corupere la mijloc duce la redenumirea fișierului în `.corrupt.<ts>` (`aof_manager.h`, `recover()`).
- **Cost O(dataset):** la fiecare pornire se reia **tot** istoricul (compactat de rewrite), deci timpul de pornire crește cu mărimea datelor. Toată starea trebuie să încapă în RAM, pentru că replay-ul o reconstruiește acolo. De aici observația Nataliei: seturile mai mari decât RAM-ul nu sunt practice.

### 5.5 Group commit
- **Ce e:** strângi mai multe scrieri și le trimiți pe disc dintr-o singură operație (un `write()`, un `fdatasync`), apoi răspunzi tuturor clienților.
- **În SomniumDB:** `AOFManager::append` pune în buffer, iar `flush_aof()` scrie lotul **înainte** să plece răspunsurile, deci niciun „OK” nu pleacă înaintea scrierii. Seamănă cu `aof_buf` din Redis.

### 5.6 Politici de sync: `always` / `everysec` / `no`
- **`always`:** `fdatasync` înainte de fiecare răspuns. Nu pierzi nimic, dar e lent.
- **`everysec`:** un thread dedicat face `fdatasync` periodic. Poți pierde ~1 s de scrieri la o pană de curent (mai mult dacă sync-ul durează).
- **`no`:** doar page cache. Pierderea depinde de kernel.
- **În SomniumDB:** `SOMNIUM_AOF_SYNC`, implementat în `aof_manager.h`.
- **Legătura cu system design:** „ce nu îți permiți să pierzi?” Alegerea politicii e exact compromisul dintre durabilitate și latență.

### 5.7 AOF rewrite (compactare de log)
- **Ce e:** AOF-ul crește la nesfârșit (`SET k 1`, `SET k 2`, … `SET k 1000`). Rewrite-ul îl înlocuiește cu **starea curentă**: un singur `SET k 1000`.
- **În SomniumDB:** `REWRITEAOF` sau automat când AOF-ul se dublează peste `SOMNIUM_AOF_REWRITE_MIN_BYTES`. Copilul `fork` scrie instantaneul, părintele adaugă coada scrisă între timp (`rewrite_from_`), apoi urmează `rename` atomic (`persistence.cpp`).

### 5.8 Snapshot
- **Ce e:** o poză completă a datelor la un moment dat, într-un fișier.
- **În SomniumDB:** `room_<nume>.bin`, scris când o cameră hibernează (`storage/snapshot_manager.cpp`). Are „magic” și versiune la început, ca fișierele invalide să fie detectate.
- **Cele 3 straturi care se suprapun (observația Nataliei):**
  1. AOF: sursa de adevăr.
  2. Snapshot-urile camerelor: un fel de cache al camerelor adormite.
  3. Rewrite-ul: compactează AOF-ul și trebuie să țină cont de camerele adormite.

  Toate trebuie să rămână consistente între ele, de unde mult cod „nu mă atinge”.

### 5.9 WAL (Write-Ahead Log) + Checkpoint ⭐
- **WAL:** regula „scrie întâi în log, apoi modifică datele”. AOF-ul e un tip de WAL.
- **Checkpoint:** periodic scrii **starea completă** pe disc (un fișier sau pagini) și notezi „log-ul până la poziția X e inclus”. La pornire încarci checkpoint-ul și aplici **doar log-ul de după X**.
- **Diferența față de modelul actual:** restartul costă cât **log-ul de după checkpoint**, nu cât tot dataset-ul. Dacă datele stau în pagini pe disc (ca la PostgreSQL sau SQLite), nici nu trebuie să încapă toate în RAM.
- **De ce contează:** e ce recomandă Natalia („uitați-vă la checkpoint și WAL”). E un candidat pentru „ce aș schimba într-un semestru în plus”.

> 🎯 **Test:** Ce s-ar întâmpla la replay dacă AOF-ul ar conține `SET k v EX 10` în loc de `expire_at = T`? Care e diferența de cost la restart între „AOF + replay complet” și „checkpoint + WAL”?

---

## 6. Memorie pe niveluri (cold storage)

### 6.1 Date hot / cold
- **Hot:** accesate des, trebuie să stea în RAM. **Cold:** accesate rar, pot sta pe disc.

### 6.2 Eviction (evacuare)
- **Ce e:** când se depășește bugetul de memorie, scoți niște date din RAM. În SomniumDB **nu le ștergi**, le muți în cold storage.
- **În SomniumDB:** `EvictionManager::evict_despised_keys` (`eviction_manager.cpp:56`), declanșat când camera are peste `SOMNIUM_MAX_KEYS` chei sau totalul depășește `SOMNIUM_MAXMEMORY`. Evacuează **doar din camera în care se scrie** (comentariul „ponytail”).

### 6.3 LRU vs LFU
- **LRU (Least Recently Used):** scoți ce n-a fost atins de cel mai mult timp.
- **LFU (Least Frequently Used):** scoți ce e accesat cel mai rar.
- **Diferența:** o scanare completă (citești o dată toate cheile) „otrăvește” LRU, pentru că toate par recente. LFU rezistă, pentru că o citire nu crește mult frecvența.
- **În SomniumDB:** **LFU aproximativ prin eșantionare.** Se iau 5 chei aleatoare din cameră, se evacuează cea cu frecvența estimată cea mai mică, iar dacă toate par „fierbinți” se mai eșantionează până la 64 (`SAMPLE_SIZE`, `EXTRA_SAMPLES`). Redis face la fel, prin eșantionare, nu cu o listă sortată.

### 6.4 Count-Min Sketch (CMS)
- **Ce e:** o structură **probabilistică** care estimează de câte ori a apărut un element, folosind memorie fixă și mică. E o matrice `DEPTH × WIDTH` de contoare. La fiecare acces, cheia e hashuită în câte o celulă pe fiecare rând, iar celulele cresc. Estimarea e **minimul** celulelor. Poate **supraestima** (din coliziuni), dar nu subestimează niciodată.
- **Analogie:** 4 urne. Fiecare om pune câte o bilă în urna lui din fiecare rând. Ca să afli de câte ori a venit cineva, te uiți la urna cea mai puțin plină dintre ale lui.
- **În SomniumDB:** `utils/count_min_sketch.h`, 4 × 4096 contoare `uint16_t` (~32 KB indiferent de numărul de chei). Folosește un singur hash din care derivă indicii (Kirsch–Mitzenmacher).
- **Nuanță:** contoarele nu scad niciodată (nu există *decay*). O cheie foarte populară acum o lună pare populară și azi. Redis îmbătrânește contoarele LFU.

### 6.5 Index în RAM
- **Ce e:** un hashmap `(cameră, cheie) → poziția în cold.bin`. Un miss nu atinge discul, iar un hit citește exact o înregistrare.
- **Invariant:** **o cheie e fie în RAM, fie în index, niciodată în ambele**. Astfel o valoare ștearsă nu poate „învia” de pe disc. 🐞 Review-ul a găsit un caz (eroare de citire) în care invariantul se rupe.

### 6.6 Compaction
- **Ce e:** `cold.bin` e append-only, deci vechile versiuni rămân în fișier ca „gunoi”. Compactarea rescrie doar înregistrările vii.
- **În SomniumDB:** `COMPACT` sau automat când gunoiul depășește jumătate din fișier și 64 MB. Clienții sunt **opriți** în timpul compactării (0,2–1,3 s măsurate în README).
- **Legătura cu system design:** e un candidat bun de mutat „out of hours”, adică exemplul Nataliei cu sync-ul de 5 ore.

### 6.7 TTL / expirare
- **Ce e:** o cheie cu termen de expirare (`SET k v EX 10`, `EXPIRE`). Se șterge **leneș** (la acces, o cheie expirată contează ca absentă) și **activ** (watchdog-ul o curăță periodic cu `clean_expired_keys`).
- **În SomniumDB:** `Record::expire_at` e un timp **absolut** în ms (state logging, vezi 5.3).

> 🎯 **Test:** De ce CMS și nu un `unordered_map<cheie, contor>`? De ce eșantionare și nu sortarea tuturor cheilor? Ce garantează invariantul „RAM sau index, niciodată ambele”?

---

## 7. Camerele (rooms)

### 7.1 Partiție (room)
- **Ce e:** un spațiu de chei separat, cu propriul hashmap și propriul lacăt. Seamănă cu bazele de date numerotate din Redis (`SELECT 0..15`), dar cu nume și cu ciclu de viață propriu.
- **În SomniumDB:** `core/room.h` și `core/rooms.cpp`. Comanda `ROOM nume` schimbă camera conexiunii.

### 7.2 Hibernare ⭐ (selling point-ul)
- **Ce e:** o cameră nefolosită de 10 s (`ROOM_IDLE_MS`) e salvată într-un snapshot pe disc și scoasă din RAM. La prima comandă care o folosește, se trezește (se încarcă din snapshot).
- **Analogie:** camerele unui hotel. Încălzirea merge doar în camerele ocupate.
- **De ce contează:** **costul RAM-ului e proporțional cu ce e folosit acum, nu cu totalul datelor.** Pentru mulți utilizatori mici care nu sunt activi toți deodată (multi-tenant), e un avantaj real de cost. E argumentul tău pentru „cohort mic, preț mai bun”.

### 7.3 Ciclul de viață
```
Sleeping → Loading → Active → Hibernating → Sleeping
```
- Sub `room_mutex`, starea e mereu `Sleeping` sau `Active`. `Loading` și `Hibernating` se văd doar de cititorii fără lacăt (de exemplu `ROOM.INFO` în timpul I/O-ului).

### 7.4 Bugetul de camere active
- **Ce e:** cel mult **3** camere în afara stării Sleeping (`MAX_ACTIVE_ROOMS` în `database.h`). Când bugetul e plin, comanda primește `-ERR ROOMS FULL`, nu se depășește bugetul în tăcere. Camera `default` e **pinned** (nu hibernează).
- **De ce contează:** pune o limită dură pe RAM. E prima parte a întrebării Nataliei „ce problemă rezolvă bugetul de 3?”.
- **Limită de discutat:** 3 e o constantă în cod, nu o setare. Și 3 camere active pot fi oricât de mari, deci bugetul real de memorie e dat de `SOMNIUM_MAXMEMORY`.

> 🎯 **Test:** Ce se întâmplă cu un client care trimite `ROOM a`, `ROOM b`, `ROOM c`, `ROOM d` la rând, în 2 secunde?

---

## 8. Sisteme distribuite

### 8.1 Replicare
- **Ce e:** aceleași date ținute pe mai multe noduri (servere), pentru disponibilitate și reziliență.

### 8.2 Leader–follower vs multi-leader
- **Leader–follower (Redis clasic):** un singur nod acceptă scrieri, ceilalți copiază. Fără conflicte, dar dacă pică liderul trebuie ales altul.
- **Multi-leader / leaderless:** **orice nod** acceptă scrieri. Conflictele sunt inevitabile și trebuie rezolvate automat.
- **În SomniumDB:** **multi-leader**. Fiecare nod își trimite scrierile locale tuturor peer-ilor (`SOMNIUM_PEERS`), câte un thread pe peer (`storage/replicator.cpp`).

### 8.3 Consistență eventuală și convergență ⭐
- **Consistență eventuală:** dacă scrierile se opresc, toate nodurile ajung **în cele din urmă** la aceeași stare. Între timp, două noduri pot răspunde diferit la același `GET`.
- **Convergență:** proprietatea că nodurile care au primit **aceleași** actualizări, **în orice ordine**, au **aceeași** stare.
- **De ce contează:** Natalia întreabă „ce înseamnă *converge* aici?”. Răspunsul e definiția de mai sus, aplicată pe LWW (8.5).

### 8.4 CRDT (Conflict-free Replicated Data Type)
- **Ce e:** o structură de date proiectată astfel încât fuziunea (*merge*) a două stări să fie:
  - **comutativă:** A∪B = B∪A, ordinea nu contează;
  - **asociativă:** gruparea nu contează;
  - **idempotentă:** A∪A = A, un mesaj primit de două ori nu strică nimic.

  Din cele trei proprietăți convergența e garantată matematic, fără coordonare între noduri.
- **În SomniumDB:** fiecare cheie e un **LWW-Register**. Comenzile sunt `CRDTMERGE key value ts node [expire_at]` și `CRDTDEL key ts node` (`core/crdt.cpp`).

### 8.5 LWW (Last-Writer-Wins)
- **Ce e:** la conflict câștigă scrierea cu versiunea **mai mare**. La SomniumDB versiunea e perechea `(timestamp, node_id)`, comparată lexicografic (`struct Version` în `database.h`). `node_id` rupe egalitatea când timestamp-urile sunt egale.
- **Ce pierzi:** dintre două scrieri concurente, **una dispare în tăcere**. LWW nu „combină” nimic.

### 8.6 Ceas fizic vs logic
- **Ceas fizic:** ora sistemului. Ceasurile a două servere nu sunt niciodată perfect sincronizate (*clock skew*), iar ceasul poate sări înapoi (NTP).
- **Ceas logic (Lamport):** un contor care crește la fiecare eveniment și la fiecare mesaj primit. Respectă cauzalitatea, dar nu are legătură cu timpul real.

### 8.7 HLC (Hybrid Logical Clock)
- **Ce e:** combină cele două. 48 de biți de milisecunde fizice plus 16 biți de contor logic. Versiunea:
  - e mereu ≥ ceasul fizic;
  - crește strict la fiecare scriere locală;
  - „sare” peste orice versiune văzută de la alții.
- **În SomniumDB:** `core/hlc.h`. `next()` = max(ceas fizic, ultima + 1, versiunea suprascrisă + 1). `observe()` la merge-uri primite.
- **Gardă:** `SOMNIUM_MAX_CLOCK_OFFSET_MS` (10 minute) respinge timestamp-urile prea departe în viitor. Altfel un nod cu ceasul greșit ar câștiga toate conflictele.

### 8.8 Tombstone (marcaj de ștergere)
- **Ce e:** când ștergi o cheie într-un sistem replicat, nu o poți doar scoate. Dacă un peer îți trimite apoi o scriere **mai veche**, n-ai ști că e veche și cheia ar „învia”. Păstrezi deci un **tombstone**: „cheia k a fost ștearsă la versiunea V”.
- **În SomniumDB:** `tombstones_` în `database.h` (cameră → cheie → versiune), doar când replicarea e activă.
- **Ștergere vs scriere concurentă (întrebarea Nataliei):** se compară versiunile. Câștigă versiunea mai mare, fie ștergerea, fie scrierea.

### 8.9 Frontier și watermark (colectarea tombstone-urilor)
- **Problema:** tombstone-urile ocupă memorie la nesfârșit.
- **Frontier:** fiecare nod anunță periodic `REPLFRONTIER node F`, adică „toate scrierile mele cu versiune ≤ F v-au fost livrate”.
- **Watermark:** **minimul** frontierelor primite de la toți peer-ii. Orice tombstone sub watermark poate fi uitat, pentru că nicio scriere mai veche nu mai poate sosi. Algoritmul vine din Wuu & Bernstein (1984).
- **În SomniumDB:** `frontiers_`, `watermark_` și `collect_tombstones()` (`crdt.cpp`). Scrierile sub watermark sunt ignorate ca „vechi” (`stale()`).
- 🐞 Trei bug-uri din review sunt aici:
  - frontiera e trimisă și după merge-uri eșuate;
  - un nod necunoscut e numărat ca peer;
  - merge-urile pot ajunge în camera greșită.

  Le înțelegi complet doar după ce stăpânești 8.8–8.9.

### 8.10 Phi accrual failure detector
- **Ce e:** în loc de „peer mort / viu” după un timeout fix, calculezi **cât de suspect** e peer-ul din istoricul intervalelor dintre heartbeat-uri: φ = −log10(probabilitatea ca heartbeat-ul să întârzie atât). φ = 1 înseamnă ~10% șanse să fie doar întârziere, φ = 3 înseamnă ~0,1%. Folosit de Cassandra și Akka.
- **În SomniumDB:** `server/metrics.cpp:41`, exportat ca `db_peer_phi`. Contează doar pentru observabilitate: siguranța nu depinde de el, pentru că merge-urile sunt idempotente (`replicator.h`).

### 8.11 Teorema CAP (pe scurt)
- **Ce e:** la o partiție de rețea (P), un sistem distribuit alege între **C**onsistență (toți văd aceeași valoare, eventual refuzând cereri) și **A**vailability (răspunde mereu, chiar cu date vechi).
- **În SomniumDB:** **AP**. Fiecare nod acceptă scrieri chiar dacă nu își vede peer-ii, iar stările converg după aceea.

> 🎯 **Test:** Nodul 1 scrie `k = a` la ts 100, nodul 2 șterge `k` la ts 105, iar mesajele ajung invers. Ce stare are fiecare nod la final? De ce e nevoie de tombstone? Când poate fi uitat?

---

## 9. Rețea și robustețe

### 9.1 Client lent
- **Ce e:** un client care trimite comenzi mai repede decât le citește răspunsurile (sau nu le citește deloc). Serverul trebuie să țină răspunsurile netrimise în `out_buf`, care crește fără limită. Un singur client lent poate umple RAM-ul serverului.
- **În SomniumDB:** `net::Client` are `in_buf` și `out_buf` (`net/connection.h`).

### 9.2 Backpressure
- **Ce e:** mecanismul prin care un sistem supraîncărcat îi spune producătorului să încetinească, în loc să acumuleze la nesfârșit.
- **În SomniumDB:** limite pe client (**128 MB input** pentru clienții autentificați, `connection.cpp:18`, **32 MB output**, `MAX_REPLY`) și un **buget global** pentru toți clienții (`SOMNIUM_MAX_CLIENT_BUFFERS`, implicit 1 GB). La depășire, clientul e **deconectat**.
- **De ce deconectare:** e singura acțiune care eliberează memoria garantat și imediat. Redis face la fel (`client-output-buffer-limit`).
- **De ce buget global:** 10.000 de clienți × 32 MB = 320 GB. Limita pe client singură nu protejează serverul. Răspunsul complet e la Pasul 6.

### 9.3 TLS
- **Ce e:** criptarea conexiunii, adică protocolul din spatele HTTPS.
- **În SomniumDB:** `SOMNIUM_TLS_CERT` + `SOMNIUM_TLS_KEY`, prin OpenSSL. Când sunt setate, portul acceptă doar TLS, iar replicarea e criptată și ea.

### 9.4 Autentificare
- `SOMNIUM_PASSWORD`. Până la `AUTH`, conexiunea poate trimite doar `AUTH`, `HELLO` și `QUIT`, iar după 10 s fără autentificare e închisă (`net/auth.cpp`). Serverul refuză să pornească pe o adresă publică fără parolă.

> 🎯 **Test:** De ce nu e suficientă doar limita de 32 MB pe client?

---

## 10. Calitate și testare

### 10.1 Unit test vs test de integrare
- **Unit test:** testează o componentă izolată (de exemplu `tests/hlc_test.cpp`, `tests/resp_test.cpp`).
- **Integrare:** pornește serverul real și vorbește cu el prin rețea (suitele Python `tests/s*_test.py`, rulate de `tests/run_all.sh`).

### 10.2 Sanitizers
Instrumente ale compilatorului care adaugă verificări la rulare:
- **ASan (AddressSanitizer):** acces în afara unui buffer, use-after-free, leak-uri.
- **UBSan (UndefinedBehaviorSanitizer):** comportament nedefinit (overflow pe `int` cu semn, shift invalid, pointeri nealiniați).
- **TSan (ThreadSanitizer):** **data races** între thread-uri. E direct relevant pentru modelul de concurență.
- **În SomniumDB:** `.github/workflows/ci.yml:52` (ASan + UBSan) și `ci.yml:76` (TSan).

### 10.3 Fuzzing
- **Ce e:** generezi automat milioane de intrări aleatoare și mutate și verifici că programul nu crapă. libFuzzer ghidează mutațiile după ce cod nou se acoperă (*coverage-guided*).
- **În SomniumDB:** `tests/fuzz_resp.cpp` (parserul RESP) și `tests/fuzz_commands.cpp` (comenzile executate direct pe `Database`, **fără socket-uri**). Fiecare rulează 60 s în CI (`ci.yml:85+`).
- **De ce contează:** parserul e prima linie expusă la internet. Natalia: „CI-ul cu sanitizere și fuzzing e rar la un proiect de această mărime”.

### 10.4 CI (Continuous Integration)
- **Ce e:** la fiecare push, un server compilează proiectul și rulează toate testele automat.
- **În SomniumDB:** GitHub Actions, `.github/workflows/ci.yml`.

> 🎯 **Test:** Ce tip de bug prinde TSan pe care ASan nu-l prinde? De ce `fuzz_commands` e o dovadă că engine-ul se poate testa parțial fără rețea?

---

## 11. Arhitectură

### 11.1 God class
- **Ce e:** o clasă care știe și face prea multe. Orice modificare riscă să strice altceva, iar clasa e greu de testat izolat.
- **În SomniumDB:** `Database` (`core/database.h`) se ocupă de execuția comenzilor, camere, persistență, CRDT, tombstone-uri, rewrite cu fork, Pub/Sub și formatarea RESP. E împărțită pe mai multe `.cpp` (`commands.cpp`, `rooms.cpp`, `crdt.cpp`, `persistence.cpp`), dar e **o singură clasă** cu o singură stare. `main.cpp` ține bucla și variabilele globale (`g_tls`, `g_eventfd`, `g_server_fd`, …).

### 11.2 Separation of concerns și modularizare
- **Ce e:** fiecare modul are o singură responsabilitate și comunică prin interfețe clare.
- **Propunerea Nataliei:**
  - **Engine:** keyspace + camere, logica pură.
  - **Persistență:** AOF, snapshot-uri, rewrite.
  - **Replicare:** CRDT, peer-i, frontiere.
  - **Rețea:** io_uring, clienți, RESP, TLS.

### 11.3 Testare fără socket-uri / dependency injection
- **Ce e:** engine-ul primește dependențele (de exemplu „unde scriu log-ul”, „ce oră e”) ca parametri sau interfețe, nu le creează singur. În teste poți pune un fals: un log în memorie, un ceas controlat.
- **Exemplu existent:** `SOMNIUM_CLOCK_OFFSET_MS` e o formă rudimentară de „ceas injectat” pentru teste.

### 11.4 Tech debt (datorie tehnică)
- **Ce e:** costul viitor al scurtăturilor de azi. Ca la un credit: „plătești dobândă” (timp, bug-uri) la fiecare modificare, până „returnezi” datoria printr-un refactor.
- **Cum folosește Natalia termenul:** „plătiți pentru ambele modele de concurență”, „cod nu mă atinge”, „dacă un GET durează 50 s, ai tech debt”.

---

## 12. System design: cele 5 întrebări

| Întrebare | Ce înseamnă | Unde o vom aplica |
|---|---|---|
| **Câți useri targetezi?** | Dimensionarea: 100, 10.000 sau 10 milioane schimbă complet arhitectura | Pasul 10 |
| **Read-heavy sau write-heavy?** | Un cache e de obicei read-heavy. Write-heavy împinge spre AOF, sync și replicare | Pasul 10 |
| **Ce nu îți permiți să pierzi?** | Latența? Datele (durabilitate)? Acuratețea (consistență)? | Pașii 3, 7, 10 |
| **Câtă latență îți permiți?** | p50 și p99 pentru `GET` (de exemplu sub 1 ms). Ce operații pot fi lente (compactarea, noaptea) | Pașii 5, 10 |
| **Cât costă?** | RAM, CPU, disc, mentenanță. „10.000 €/lună pentru 10.000 de useri = ai pierdut din start” | Pasul 10, hibernarea |

---

## Rezumat într-o frază pentru fiecare componentă

- **io_uring + event loop:** un thread servește toți clienții fără să se blocheze.
- **Camere + hibernare:** RAM-ul plătește doar pentru camerele folosite acum.
- **AOF cu state logging:** sursa de adevăr. Replay-ul e determinist, pentru că se aplică starea, nu se re-execută comanda.
- **Rewrite cu fork:** compactează AOF-ul fără să oprească serverul (copy-on-write).
- **Cold storage + CMS:** cheile rare ajung pe disc, alese prin LFU aproximativ.
- **CRDT LWW + HLC + tombstone-uri:** replicare multi-leader care converge fără coordonare.
- **Limite de buffer:** un client lent nu poate dărâma serverul.
- **Sanitizers + fuzzing în CI:** bug-urile de memorie și de concurență sunt prinse automat.

**Pasul următor (1):** harta proiectului, adică drumul complet al unui `SET`, de la socket la răspuns.
