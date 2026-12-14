# Stability Progress

A step-by-step plan for the stability and continuity problems found by stress-testing SomniumDB after the refactor plan (`refactorprogress.md`) was completed. The six problems that could be fixed in place are already fixed in #43 (see [Done](#done)). What remains here changes behaviour or the persistence model, so each item is one pull request with its own test, and one item needs a decision first.

## Objectives

1. **A restart must succeed wherever the server ran.** A server that stayed within its memory budget for weeks must not need more memory, or crash, when it starts again.
2. **Background maintenance must not stall clients.** Work that runs on its own (expiry, compaction) must take bounded time per step, however large the dataset grows.
3. **Disk usage must be bounded by live data.** Files must not grow without limit under a steady workload.
4. **A write the server acknowledges must survive a restart.** When it cannot, the client must be told.

## Ground rules

- **One step, one pull request.** Branch from the latest `origin/main`; when a step is merged, set its status to `DONE`, add the PR number, and note anything that changed from the plan.
- **Every step ships with a test that fails on `main`.** New tests go in `tests/stab_test.py` (registered in `tests/run_all.sh`) unless a suite already owns the area.
- **Performance steps report before and after**, measured out of process on a Release build, with the commands in the pull request. A latency claim needs a probe in a separate process: Python client threads in one process share the GIL and hide the server's own stalls.
- **Persistence steps prove continuity.** Any step that touches the AOF, snapshots or cold storage must show, across a restart, that every acknowledged write is present and that every deleted key stays deleted (including keys that were in cold storage).
- **CI is the gate.** All four jobs green: the ASan + UBSan suite, TSan, both fuzzers and the benchmark.

## Status

| Step | Title | Status |
| --- | --- | --- |
| STAB-1 | Honour the memory budget during AOF replay | DONE (#45) |
| STAB-2 | Compact cold storage automatically | DONE (#46) |
| STAB-3 | Incremental expiry | DONE (#47) |
| STAB-4 | Refuse writes the AOF cannot take (D1) | DONE (#48) |
| STAB-5 | Fixes from the STAB-4 and SEC hardening review | In review (branch `stab/stab-5-aof-fixes`) |

## Current state

Findings from stress-testing `main` at `b8d6f7b` (2026-10-16) on the Release and ASan builds. Each was reproduced and measured.

| # | Finding | Evidence | Where | Step |
| --- | --- | --- | --- | --- |
| 1 | AOF replay inserts every key into RAM and never evicts, so a restart ignores `SOMNIUM_MAXMEMORY` and `SOMNIUM_MAX_KEYS`. Eviction only runs after a live command touches the room. A dataset kept mostly in cold storage must fit in RAM at every restart, or the process is killed for lack of memory and the restart loops | With `SOMNIUM_MAX_KEYS=1000 SOMNIUM_MAXMEMORY=2000000` and 30,000 keys written: 1,000 keys and 320 KB resident while running, 29,986 keys and 9.6 MB resident after a restart (30x the budget) until the first command | `Database::replay_record`, `src/core/persistence.cpp` | STAB-1 |
| 2 | `cold.bin` only shrinks on a manual `COMPACT`. Every command that reads a cold key reloads it into RAM, and the eviction that follows appends a new record and leaves the old one obsolete, so under a read/evict workload the file grows until the disk is full | On a 4 MB tmpfs, eviction churn alone refilled 2.4 MB of freed space within 20 commands | `EvictionManager`, `src/storage/eviction_manager.cpp` | STAB-2 |
| 3 | Every 5 seconds the watchdog scans every key of every room while holding that room's lock. The command thread blocks on the same lock, so every client waits for the scan. The pause grows linearly with the keys in a room | Release build, 995,115 keys in `default`, `GET` probe every 2 ms from another process: p50 0.14 ms, max 237 ms, a stall of more than 20 ms every 5 seconds | `Database::clean_expired_keys`, `src/core/commands.cpp` | STAB-3 |
| 4 | When an AOF write fails (disk full, I/O error) the handlers ignore `AOFManager::append()`'s result: the mutation stays in RAM and the client gets `+OK`. The write is not in the AOF, so it is not replicated (the replicator reads the AOF) and is lost on restart. The comment on `append()` says the server never acknowledges falsely | On a tmpfs with room for 7 of them, 12 of 12 large `SET`s returned `+OK`; the 5 that did not fit were gone after a restart | every write handler in `src/core/commands.cpp` and `src/core/crdt.cpp` | STAB-4 |

## STAB-1: Honour the memory budget during AOF replay

**Why:** finding 1. A restart is when the server can least afford to fail.

**Do:**
1. Make every replay path aware of cold storage first. Today replay only looks at `room->keys`, which is correct only because nothing is ever evicted during replay. `put` must drop a cold copy before inserting; the `DEL`, `CRDTDEL`, `EXPIRE`, `PEXPIRE` and `PERSIST` branches must find and change a key that is in cold storage. This keeps the invariant in `src/storage/eviction_manager.h`: a key lives in RAM or in cold storage, never both. Without this, a key evicted during replay comes back when a later `DEL` record misses it.
2. After each applied record, evict the room down to its limits with the same `evict_despised_keys` that live commands use, so peak resident memory stays within the budget during replay as well as after it.

**Behaviour change:** after a restart, keys over the budget start in cold storage instead of RAM. The README sentence "on restart the AOF replays the full state into RAM" changes accordingly.

**Done when:**
- a test writes ten times the `SOMNIUM_MAXMEMORY` budget, restarts, and reads `INFO` before any other command: keys and resident bytes are within the budget;
- every key reads back its exact value, with its TTL;
- keys deleted before the restart stay deleted, including keys deleted while they were in cold storage and keys whose `SET` and `DEL` records both fall after an eviction during replay;
- startup time for a large AOF is measured before and after, and stated in the pull request.

**Files:** `src/core/persistence.cpp`, possibly `src/core/database.cpp`, `tests/stab_test.py`, `README.md`.

**Result:** `lookup`'s reload from cold storage is now `Database::reload` (no expiry check), and every replay branch finds a key through it; `replay_record` evicts after each record. `sec_replay_budget` in `tests/stab_test.py`: 2,000 keys of 1 KB with `SOMNIUM_MAXMEMORY=200000 SOMNIUM_MAX_KEYS=100`; on `main` `INFO` after the restart shows 1,800 keys and 1,995,290 bytes, on the branch both are within the limits. Without the cold-storage `DEL` (eviction alone), keys deleted before the restart come back. Startup on a 215 MB AOF (1M `SET`s of 100 bytes, 631,971 keys, Release, WSL, median of 5): no budget 1.49 s on `main`, 1.45 s on the branch; `SOMNIUM_MAXMEMORY=20000000` 1.30 s on `main` (139 MB resident, 176 MB peak RSS), 4.42 s on the branch (20 MB resident, 97 MB peak RSS, 99 MB `cold.bin`). The extra time is one `pwrite` per evicted key and one `pread` per overwrite of a cold key.

**Not in this step:**
- making `cold.bin` survive a restart, so that replay would not need to rebuild it, is a persistence format change;
- replay writes evicted records to `cold.bin`, and a key written many times in the AOF becomes many obsolete records there. STAB-2 reclaims them; if startup alone fills the disk on a real dataset, do STAB-2 first.

## STAB-2: Compact cold storage automatically

**Why:** finding 2. Without it, the disk-full handling fixed in this plan's first pull request is only a matter of time.

**Do:**
1. Run `compact()` automatically when obsolete bytes exceed half of `cold.bin` and a fixed minimum (the 64 MB default of `SOMNIUM_AOF_REWRITE_MIN_BYTES` is a reasonable start). Check after eviction, which is where the file grows. Prefer a constant to a new setting until a deployment needs one.
2. After a failed compaction, wait before retrying (for example until the file has grown by the minimum again), as `AOFManager::rewrite_due` resets its base after every attempt. A full disk must not cause an attempt on every command.

**Behaviour change:** `cold.bin` shrinks without `COMPACT`. Compaction runs on the command thread, so clients pause while it runs; with a 50% trigger its cost is amortised over the writes that made the garbage, but a single compaction of a large file is still one long pause. Measure it, and state it in the pull request.

**Done when:**
- a churn test with `SOMNIUM_MAX_KEYS=0` (every command evicts everything) runs thousands of reload and evict cycles, and `cold.bin` stays within twice the live cold data plus the minimum;
- every key still reads back its own value;
- with compaction made to fail (`cold.bin.tmp` as a directory, as in `tests/s1_test.py`), the server does not retry on every command.

**Files:** `src/storage/eviction_manager.h`, `src/storage/eviction_manager.cpp`, `tests/stab_test.py`.

**Result:** `EvictionManager::compact_due()` (inline, three comparisons) is checked after the eviction in `execute_in_room`. The minimum is the constant `kAutoCompactMin` (64 MB). `compact()` sets the retry point to the current size plus the minimum, and clears it on success, so a failed manual `COMPACT` also delays the automatic one. The changes from the plan: `src/core/commands.cpp` holds the call, and `compact()` now buffers its output (one `write()` per MB instead of one per record) and reads only the deadline of each record to skip expired ones. Tests: `sec_cold_autocompact` (2,000 reload and evict cycles of 100 KB values, about 200 MB: `cold.bin` peaks at 199 MB on `main`, within 2 x 1 MB + 64 MB here) and `sec_cold_autocompact_failure` (1 failed attempt in 1,000 cycles, where a variant without the retry point makes 323; once the cause is removed, compaction resumes). Pause of one compaction (`COMPACT`, Release, WSL; first run with obsolete data, then the same live data with none), before and after buffering: 632k records of 120 bytes (76 MB live) 1,858 / 1,161 to 1,336 ms, now 1,312 / 678 to 808 ms; 126k records of 1 KB (129 MB) 543 / 313 to 341 ms, now 300 / 200 to 206 ms; 12.7k records of 10 KB (127 MB) 192 / 137 to 144 ms, now 125 / 88 to 104 ms. What remains is one `pread` per record and the rebuilt index, so the pause grows with the number of live cold keys more than with their size.

**Not in this step:** incremental or background compaction. Do it only if the measured pause is too long for a real dataset.

## STAB-3: Incremental expiry

**Why:** finding 3.

**Do:**
1. Bound the work done under one room lock. Two ways that fit the code:
   - **Cursor (recommended):** each watchdog tick resumes a per-room cursor over the hash table's buckets and examines at most a fixed number of entries (for example 1,000) per lock hold, releasing the lock between batches. A rehash may make a pass skip or revisit a few keys; that is harmless, because lazy expiry in `Database::lookup` still hides expired keys and the next pass catches them.
   - **Sampling, as Redis does:** sample keys with a deadline and repeat while many of them have expired. It needs an index of keys with a TTL, since random keys in a mostly persistent room are rarely expired, and that index costs memory per key.
2. Keep deleting through `Database::erase`, so key counts and resident bytes stay exact, and keep the lock order documented in `src/core/room.h` (`rooms_mutex` before `room_mutex`).
3. Skip sleeping rooms without taking their lock; they hold no keys in RAM.

**Behaviour change:** none that a client can observe, except latency. Expired keys stay in RAM a little longer before their memory is reclaimed; reads already treat them as missing.

**Done when:**
- the measurement in finding 3, repeated for 30 seconds, shows no stall above 10 ms where `main` shows about 240 ms;
- a test sets many keys with a short `PX` and reads none of them, and `INFO` reaches 0 keys within a bounded time;
- the TSan job (`tests/s4_test.py`, commands and watchdog under load) passes.

**Files:** `src/core/commands.cpp` (`clean_expired_keys`), `src/core/room.h`, possibly `src/server/watchdog.cpp`, `tests/stab_test.py`.

**Result:** the cursor way, with two changes from the plan. First, one call still makes a full pass, so there is no per-room cursor to keep between ticks. The cursor is a local bucket index: the room lock is held for at most 1,024 buckets and released between batches, and the registry lock only while the active rooms are copied. Second, the watchdog sleeps 100 us between batches. A mutex is not fair: without the pause, the watchdog takes the lock again before the woken command thread, and the stall only moves. Only `src/core/commands.cpp` and `tests/stab_test.py` change. `sec_incremental_expiry` loads 500,000 keys and 20,000 with `PX 100`, probes `GET` from another process for 6 s (more than one watchdog period), then waits for `INFO` to show only the persistent keys. The worst `GET` is 87.5 ms on `main` (224 ms under ASan) and under the 50 ms limit here. Measurement as in finding 3 (Release, WSL, 1,000,000 keys in `default`, `GET` every 2 ms from another process, 30 s): on `main` p50 0.23 ms, p99.9 0.99 ms, max 210 ms, 6 stalls over 20 ms; here p50 0.28 ms, p99.9 1.43 ms, max 3.6 ms, none over 10 ms. Without the pause: max 99.8 ms, 27 over 10 ms. The TSan run of `tests/s4_test.py` passes.

**Not in this step:** expiring keys in cold storage. Their records are dropped by compaction (`compact()` already skips expired records), so STAB-2 covers them.

## STAB-4: Refuse writes the AOF cannot take

**Why:** finding 4, decided as D1.

**Result:** a failed `flush()` keeps its batch and retries it on the next one. `AOFManager::writable()` is true while the last write succeeded, and otherwise retries the batch. The eight write commands are `Scope::Write` in the command table, and `execute_in_room` refuses them with `-MISCONF` before they touch RAM. Only the first failure is logged. `REPLFRONTIER` advances only after a successful flush. Under `always`, a failed `fdatasync` exits; that path has no test, because making `fdatasync` fail needs root. `sec_refused_writes`: with the file-size limit reached, all eight write commands get `-MISCONF` and RAM is unchanged; after the limit is lifted, the next write succeeds; after a restart, the kept batch is present and the refused writes are not. On `main`, every write returns `+OK` and the large `SET` is lost. Deep pipeline (`SET -c 50 -P 64`, 1M, Release, WSL, median of 5): 629,327 ops/s on `main`, 629,723 here.

**Not in this step:** the batch in flight when the disk fills is still acknowledged before it reaches the file. Closing that gap means holding every reply until the next successful flush.

## STAB-5: Fixes from the STAB-4 and SEC hardening review

**Why:** a code review of `c88b90f` (STAB-4) and `2914a78` (SEC hardening) found these bugs. Each one is fixed in its own commit.

| Bug | Fix | Test |
| --- | --- | --- |
| A torn AOF (partial write that `ftruncate` could not cut off) refused every write until a manual `REWRITEAOF`: the file stops growing, so `rewrite_due()` never fired | A torn AOF is due for a rewrite, at most one attempt a second | none: making `ftruncate` fail needs root |
| Every refused write retried the whole kept batch (open, write, truncate, close) | `writable()` retries once between two flushes of the loop | `sec_refused_writes`: 20,000 pipelined refused `SET`s take at most 3x as long as 20,000 `GET`s (0.155 s against 0.034 s on `main`) |
| With the AOF closed and no batch kept (failed open at startup or after a rewrite), a write passed the gate, got `+OK` and was lost. The retry path also appended to an empty file without the v3 header, and the next start guessed v2 | `flush()` opens a closed AOF even with an empty batch, through the same path as startup (`open_locked`, header included). The first error of a run is logged, including a failed open | `sec_aof_open_failure`: read-only AOF at startup |
| `auth_failures` was never reset and counted on authenticated connections | Reset on a successful `AUTH`; count only before authentication | `sec20_auth_log` |
| `_exit(1)` after a failed `fdatasync` dropped buffered `stdout` | `fflush(stdout)` first | none: needs root |

**Not in this step:** `REPLFRONTIER` accepts any node id while there is room for `peer_count_ + 1` entries. One invented or misconfigured id fills the spare slot: the last real peer is then refused with `too many replication nodes`, and the invented id counts as heard, so the watermark can advance without that peer and its undelivered writes are later dropped as stale. `SOMNIUM_PEERS` carries no node ids, so the server cannot tell real peers from others. Fixing it needs ids in the peer list (for example `host:port@id`) or frontiers that expire; deferred.

## Decisions for the team

| # | Question | Recommendation |
| --- | --- | --- |
| D1 | When the AOF cannot be written, should a write still be applied and acknowledged (finding 4)? | **Decided (2026-11-12): gate and retry, see STAB-4.** Strict write-ahead, recommended below, was written before group commit (#44): it needs one `write()` per command and would take the deep pipeline back from 862k to about 142k ops/s. With `SOMNIUM_AOF_SYNC=always`, a failed `fdatasync` exits, as in Redis. Original recommendation: **Write ahead: append to the AOF before changing RAM, and on failure reply `-MISCONF` and change nothing.** The handlers already compute the full record (value, absolute deadline, version) before the mutation, so the order can be swapped one handler at a time. The alternatives are worse. An error reply alone, with the mutation kept, leaves RAM, disk and the peers disagreeing: readers see a value that will vanish on restart. Refusing every write while the AOF is unhealthy, as Redis does, needs a way to learn that space is back, and without a write to try there is no reliable signal. Write-ahead needs no gate: each write tries the disk, and disk-full handling (torn records are now cut off) makes a failed try leave nothing behind. One case needs a choice of its own: with `SOMNIUM_AOF_SYNC=always`, a write that reached the file but whose `fdatasync` failed may or may not survive. Redis exits in that case |

## Done

Fixed in #43, the pull request that added this plan. Each fix has a test that fails on `main` and passes after it.

| Problem | Impact on `main` | Fix | Test |
| --- | --- | --- | --- |
| A snapshot length near `SIZE_MAX` (for example `0xFF` bytes) wrapped the loader's bounds check, and allocating the string threw `std::length_error` | The process aborted on every start that replayed a record for that room | Compare against the bytes left; check the v2 header length | `tests/s5_test.py`, section 8 |
| A failed AOF `write()` (disk full, `EFBIG`) left a partial record, and later appends landed after it | On restart, recovery took everything after the partial record for an incomplete tail and truncated it: 0 of 10 writes made after the disk recovered survived, while `SAVE` reported the AOF healthy | Truncate exactly the bytes the failed write left; stop appending until a rewrite if that fails too | `tests/stab_test.py` |
| A failed cold-storage write left a partial record, and the index offsets no longer matched the file | `GET` returned another key's value (11 of 14 keys in the test). All rooms share the file, so the value can belong to another room | Write records with `pwrite` at the logical end, so the next record overwrites a partial one | `tests/stab_test.py` |
| `SIGXFSZ` was not ignored | With a file-size limit (`ulimit -f`, `LimitFSIZE=`), the kernel killed the server when the AOF reached it, on every restart | Ignore it; the write fails with `EFBIG` and takes the normal error path | `tests/stab_test.py` |
| `SOMNIUM_MAXCLIENTS` (10,000) could exceed the fd limit, and a failed `accept()` was re-armed at once | A core at 100% and about a million log lines per second (11 GB in minutes) | Raise the soft fd limit at startup or lower `maxclients` with a warning; pause accepting until the next sweep and log once per second | `tests/stab_test.py` |
| The count-min sketch (one for the whole server) never decays, so after about 40,000 accesses no key looked cold and every eviction scanned the whole room | 300,000 keys: 41 `SET`s per second past the key limit, 486 ms each, with every client stalled | Stop the search for a cold key after 64 extra samples | `tests/stab_test.py` (correctness); 41 to 18,182 `SET`s per second measured |
| The replication offset is keyed by inode, which ext4 reuses after two rewrites | A saved offset inside a record stopped replication to that peer for good, with healthy heartbeats | Resend from offset 0 when the first record at the offset does not parse | `tests/stab_test.py` |
| `DEL a b` deleted only `a` | Clients silently kept every key after the first | Delete every key, one AOF record per key | `tests/s7_test.py`, `tests/s13_test.py` |

## Deferred

| Item | Trigger |
| --- | --- |
| Identify the AOF by more than its inode (for example inode and birth time from `statx`), so a reused inode can never match a saved offset that happens to fall on a record boundary of the new file. The fix in [Done](#done) catches the common case, an offset inside a record | Any report of a key present on one node and missing on its peer |
| Keep parser state between reads. The parser starts again from the beginning of the buffer on every read, so a command with the maximum of 1,048,576 arguments sent slowly costs repeated parsing: up to 50 ms pauses in the stress test, bounded by the argument limit | A latency report traced to large pipelined commands, or any change to `src/core/resp.h` |
| Age the count-min sketch (halve its counters periodically, as TinyLFU does). Without it, eviction is closer to random than LFU once the sketch saturates. It is a quality improvement, not a stability fix, since the cost of eviction is now bounded | A workload where hot keys are seen being evicted |
