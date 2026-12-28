# Single Thread Progress

A step-by-step plan to make one thread run all of SomniumDB's code, and to split the `Database` god class into classes with one job each. Today up to 7 threads share `Database` through 7 mutexes, and nearly everything that touches data is a method of that one class. After this plan one thread does all the work, no lock is left, and `Database` only owns its parts.

No step has started.

## Objectives

1. **One thread runs our code.** Expiry, hibernation, the AOF fsync, snapshot writing, replication and `/metrics` each run on a thread of their own today. Each becomes a coroutine on the event loop.
2. **Clients do not pay for it with new pauses.** Waiting for the disk and the network goes through `io_uring`, and long work is cut into slices of about 1 ms between commands.
3. **One job per class.** `Database` (32 data members, 18 command handlers, 1,146 lines in five source files) and `main.cpp` (466 lines of startup, event loop and client handling) become small classes.
4. **Fewer mechanisms at the end than at the start.** The mutexes, the condition variable, the atomics, the lock contract, the eventfd, the watchdog and the checkpoint state machine all disappear.

**What "single threaded" means here:** one thread runs SomniumDB's code. The kernel executes the disk operations submitted through `io_uring` on workers of its own, which `top -H` and `/proc/<pid>/task` list as `iou-wrk-<pid>`. They never run our code, so they need no locks (see D1 in [Decisions](#decisions)).

**What this does not promise:**
- **More than one core.** Throughput is what one core can do, and replication takes its share of it (D2).
- **An end to the pauses the command thread already has:** waking a large room (435 to 870 ms for 1,000,000 keys), compacting a cold file (0.1 to 1.3 s, STAB-2), the `fdatasync` at a segment change (about 40 ms after 300,000 `SET`s, PER-6), `SOMNIUM_AOF_SYNC=always`, and an explicit `ROOM.HIBERNATE`. They stay as they are; see [Deferred](#deferred).

## Ground rules

- **One step, one commit, one pull request.** The title in the table is the commit title. Branch from the latest `origin/main`; when a step is merged and CI is green, set its status to `DONE`, add the PR number, and note anything that changed from the plan.
- **A commit either moves code or changes it.** SOLO-1, SOLO-2 and SOLO-14 to SOLO-19 move code. The others change it.
- **The thread count only goes down.** `tests/solo_test.py` (added by SOLO-4) counts the threads of a server with everything switched on. A step that removes a thread lowers the expected number in the same commit, so its test fails on `main`.
- **Every step leaves `main` correct.** While threads remain, so do the locks, and no lock is held across a `co_await`.
- **Performance is reported before and after**, on a Release build, with the probe in a separate process: CPU per command on the deep pipeline, and the longest pause another client sees.
- **Security stays as it is:** the `AUTH` gate, the buffer limits (SEC-17, SEC-19, SEC-22), the room name rules, `0600` files, TLS between the socket and the buffers.
- **The README changes with the code.** A sentence that a step makes false is corrected in the same commit.
- **CI is the gate.** All jobs green.

## Status

| Step | Title (also the commit title) | Phase | Threads left | Status |
| --- | --- | --- | --- | --- |
| SOLO-1 | Give the ring its own class | 1. One loop | 7 | TODO |
| SOLO-2 | Give the clients their own class | 1. One loop | 7 | TODO |
| SOLO-3 | Keep looping while there is work, without the eventfd | 1. One loop | 7 | TODO |
| SOLO-4 | Serve `/metrics` from the event loop | 2. One thread | 6 | TODO |
| SOLO-5 | Fsync the AOF through the ring | 2. One thread | 5 | TODO |
| SOLO-6 | Write snapshots through the ring | 2. One thread | 4 | TODO |
| SOLO-7 | Put idle rooms to sleep from the loop | 2. One thread | 4 | TODO |
| SOLO-8 | Expire keys between commands and drop the watchdog | 2. One thread | 3 | TODO |
| SOLO-9 | Stream room snapshots to peers | 2. One thread | 3 | TODO |
| SOLO-10 | Replicate from the event loop | 2. One thread | 1 | TODO |
| SOLO-11 | Delete the locks | 3. No locks | 1 | TODO |
| SOLO-12 | Make shared state plain | 3. No locks | 1 | TODO |
| SOLO-13 | Keep the session with its connection | 4. One job per class | 1 | TODO |
| SOLO-14 | Give versions and tombstones their own class | 4. One job per class | 1 | TODO |
| SOLO-15 | Give records their own class | 4. One job per class | 1 | TODO |
| SOLO-16 | Give rooms their own class | 4. One job per class | 1 | TODO |
| SOLO-17 | Take checkpoints out of `Database` | 4. One job per class | 1 | TODO |
| SOLO-18 | Take recovery out of `Database` | 4. One job per class | 1 | TODO |
| SOLO-19 | Turn command handlers into functions | 4. One job per class | 1 | TODO |

"Threads left" counts a server with `/metrics`, `everysec`, two peers and a checkpoint in progress.

**The order is threads, then locks, then classes.** The lock contract covers rooms, records, checkpoints and expiry together. Splitting `Database` first would carry `rooms_mutex` and `room_mutex` across the new class boundaries, only to delete them later. Without locks the split is mostly moving code. Phase 1 comes first because every coroutine needs a loop it can reach, and today the ring is a local variable of `main()`.

## Current state

From `main` at `c53bf1e` (2026-12-25), read from the code and checked on a running server.

| Thread | Started at | Work | Removed by |
| --- | --- | --- | --- |
| Command thread | `main.cpp:333` | The event loop and every command | stays |
| `/metrics` | `metrics.cpp:191` | One scrape at a time, with blocking calls | SOLO-4 |
| AOF sync | `aof_manager.cpp:81` | One `fdatasync` per second (`everysec`) | SOLO-5 |
| Snapshot writer | `persistence.cpp:47` | Writes the image of one room; a new thread for every image | SOLO-6 |
| Watchdog | `watchdog.cpp:10` | Every 5 s: removes expired keys, puts idle rooms to sleep | SOLO-7, SOLO-8 |
| Replicator, one per peer | `replicator.cpp:124` | Reads the AOF and snapshots, sends them, waits for the replies | SOLO-9, SOLO-10 |

| # | Finding | Where | Step |
| --- | --- | --- | --- |
| 1 | 41 places take one of 7 mutexes. A `SET` takes four of them, five for a new key, although only the command thread runs commands | contract in `room.h:13` | SOLO-11, SOLO-12 |
| 2 | **A bug that threads cause today:** a command for a room that the watchdog is putting to sleep stops every client until the snapshot is on disk, because the command thread waits for that room's lock. With a snapshot delay of 1.5 s, the `PING` of another client took 1,436 ms instead of 0.06 ms. Without that test delay it lasts as long as saving and freeing the room, about 0.2 to 0.5 s for 1,000,000 keys (estimated from the times below) | `commands.cpp:17`, `rooms.cpp:216` | SOLO-7 |
| 3 | `Database` holds client sessions, the command table and handlers, the room registry, records, CRDT versions, recovery and checkpoints. REF-3 split its file, not the class, so five source files share all its private state | `database.h` | SOLO-13 to SOLO-19 |
| 4 | `main.cpp` holds startup, the ring, the client registry and the accept path, tied together by 14 file-level variables | `main.cpp:40-122` | SOLO-1, SOLO-2 |
| 5 | The eventfd exists to wake the loop from other threads, but only the loop itself writes to it | `main.cpp:175` | SOLO-3 |
| 6 | A checkpoint is a simple loop over rooms, written as a state machine: nine members remember where it was, because it has to return to the event loop | `persistence.cpp:69` | SOLO-6 |
| 7 | Sending a room to a new peer loads all of it into RAM, and again after every refused `ROOM` | `replicator.cpp:217` | SOLO-9 |

### Measured for this plan

Release builds on WSL2 (kernel 6.18, GCC 15.2). One machine, so read the ratios rather than the absolute numbers.

| Question | Result | Used by |
| --- | --- | --- |
| What do the locks and atomics cost? Same code, with types that do nothing in their place; `-P 64`, six alternating rounds | `SET` 848 to 775 ns of CPU (-9%), `GET` 705 to 635 ns (-10%) | SOLO-11, SOLO-12 |
| Can one thread write to disk without stopping? Prototype with coroutines: 400 MB written and synced through the ring, `fdatasync` taking 136 to 318 ms | The loop never paused for more than 4.2 ms (p99 1.3 ms). One kernel worker appeared | SOLO-5, SOLO-6 |
| Does the ring keep a file open once its fsync is submitted? | **No.** Descriptor closed right after the submit: `EBADF` in 47 of 50 runs. Number taken over by another file: the fsync ran on that other file in 199 of 200. Duplicate kept open until the completion: 50 of 50 correct | SOLO-5, SOLO-6 |
| What would replication cost on the command thread? CPU per `SET`, one peer | 0.88 us for the command and 0.58 us for replication with 3-byte values; 2.67 and 2.23 us with 1 KB. With TLS: 1.54 and 1.58, 3.95 and 3.40 us | SOLO-10, D2 |
| How long is the other work that moves to the loop? 1,000,000 keys | Writing its snapshot: 89 to 359 ms. Freeing a room: 124 to 170 ms at once, at most 1.0 ms per 1,024 keys. Snapshot checksum: 1.05 ms per MB. A 4 MB replication batch: 5 to 12 ms | SOLO-6, SOLO-7, SOLO-10 |

## Design

### The loop

```text
for (;;) {
    loop.wait();       // submit, wait for a completion (not at all if a slice is waiting), run what completed
    server.reply();    // one AOF write for the whole iteration, then the replies
    loop.slices();     // each coroutine that yielded runs one slice
}
```

Commands stay what they are: plain function calls that run to the end. Only background work is a coroutine.

### From thread to coroutine

A thread body keeps its shape. Each blocking call becomes a `co_await`, and the locking around it goes away. The AOF sync thread, 53 lines today, becomes roughly:

```cpp
io::Task<> AOFManager::sync_loop() {
    for (auto next = Clock::now();;) {
        co_await loop_.sleep_until(next); // returns at once if the last sync took longer than the interval
        next = Clock::now() + interval_;
        if (fd_ < 0 || size_ <= synced_) continue;
        const uint64_t generation = generation_, offset = size_;
        const int fd = ::fcntl(fd_, F_DUPFD_CLOEXEC, 0); // ours until the completion
        const int result = co_await loop_.fdatasync(fd);
        ::close(fd);
        // the bookkeeping of sync_worker(), unchanged
    }
}
```

Background jobs live as long as the process, and nothing cancels them. That is enough: the server stops by signal, and a stop at any point is already handled (PER-6 to PER-10).

### Rules that replace the lock contract

They go in `src/core/room.h`, where the lock contract is today.

1. **Between two `co_await`s nothing else runs.** That is why no lock is needed.
2. **Across a `co_await` anything may have changed.** Only `Room&` stays valid, because rooms are never erased from the registry. Iterators and `Record*` do not, and the state of the room is checked again.
3. **An operation in the ring owns what the kernel uses, until its completion.** The buffer and the descriptor stay alive; a descriptor that someone else may close is duplicated first.
4. **Long work yields.** A slice is about 1 ms. After an iteration that ran many commands it may last as long as they did, up to 5 ms, or a quarter of their time: the rule PER-11 found necessary, otherwise the log grows faster than the work advances.
5. **A command never runs the loop.** It would execute other clients' commands in the middle of its own. Startup may, before the server listens.

### Where the code ends up

| Class | Its one job | Where that code is today |
| --- | --- | --- |
| `io::EventLoop` | The ring: submit, wait, timers, slices | `main.cpp` |
| `Server` | Clients: accept, read, reply, disconnect | `main.cpp` |
| `Session` | What one connection has chosen: room, protocol, channels | `Database::client_rooms`, `resp3_`, half of `PubSubManager` |
| `Versions` | CRDT time: HLC clock, frontiers, watermark, tombstones | `crdt.cpp` |
| `Keyspace` | Records of a room, in RAM and in cold storage | `database.cpp`, `commands.cpp` |
| `Rooms` | Which rooms exist and which are awake | `rooms.cpp` |
| `Checkpointer` | Getting rooms on disk and deleting the AOF they cover | `persistence.cpp` |
| `recover()` | Rebuilding the state at startup | `persistence.cpp`, `database.cpp` |
| Command functions | Check the arguments, call the parts, build the reply | `commands.cpp`, `crdt.cpp`, `rooms.cpp`, `database.cpp` |
| `Database` | Owns the parts, finds a command and runs it | what is left of `database.h` |

Dependencies point one way: commands use `Database`, which owns `Checkpointer`, which uses `Rooms`, which uses `Keyspace` and `Versions`. No part knows `Database`, and there is no `friend` between them.

### Alternatives considered

| Alternative | Why not |
| --- | --- |
| `fdatasync` on the event loop | Every client waits for the disk once per second. That is why the sync thread exists (S18) |
| Fork for snapshots, as Redis does | PER-10 removed the fork. It is a second process, and pages copied on write |
| Keep the threads and pass messages instead of sharing | Fewer locks, but still several threads |
| One loop per core, each with its own rooms | More throughput, but it goes the other way: more threads. One clean loop is also the first step towards it |
| Callbacks or hand-written state machines instead of coroutines | Every wait cuts a function in two. `checkpoint_step()` shows the result: nine members for one loop. The replicator waits in five places, up to four calls deep |
| libuv or Boost.Asio | A new dependency to replace a ring we already use. libuv does its file I/O on a thread pool |
| Split the class first | See the note on order under [Status](#status) |

## Phase 1: One loop

### SOLO-1: Give the ring its own class

**Why:** finding 4. The ring is a local variable of `main()`, and completions are told apart by comparing pointers with static tickets, so nothing outside `main.cpp` can submit anything.

**Do:**
1. `io::EventLoop` in `src/io/event_loop.{h,cpp}` owns the ring, submits, waits for at most one second, and keeps the workaround for the first wait (`main.cpp:337-351`).
2. A completion is an object with one virtual function, `complete(int result)`. Client polls, the listener and the eventfd each become one, which removes the chain of `if (ticket == ...)`.

**Behaviour change:** none.

**Done when:** CI is green with no test changed, and no `io_uring_` call is left outside `src/io/`.

**Files:** `src/io/event_loop.{h,cpp}` (new), `main.cpp`, `CMakeLists.txt`.

### SOLO-2: Give the clients their own class

**Why:** finding 4.

**Do:** `Server` in `src/server/server.{h,cpp}` takes the client registry, arming, the accept path and its error handling, `serve()`, `queue_flush()`, `deliver_pubsub()`, the replies at the end of an iteration, and the one-second sweep. The file-level variables become its members, and it receives the configuration, the database and the TLS context in its constructor. `main()` keeps startup: configuration, descriptor limit, TLS, bind, building the parts, and the loop.

**Behaviour change:** none.

**Done when:** CI is green with no test changed; `main.cpp` is under 200 lines and has no mutable file-level variable.

**Files:** `src/server/server.{h,cpp}` (new), `main.cpp`, `CMakeLists.txt`, `README.md` (project structure).

### SOLO-3: Keep looping while there is work, without the eventfd

**Why:** finding 5. The loop writes to the eventfd only to wake itself: for a client that used up its turn of 8,192 commands, and for a checkpoint with more to copy. To find that client again, `pump_work()` copies and walks the whole client list.

**Do:**
1. `Server` keeps a list of the clients that still have complete commands in their buffer; they get their next turn in the next iteration.
2. While that list is not empty, or `checkpoint_step()` has more to copy, the loop submits without waiting.
3. Delete the eventfd, its ticket and buffer, `queue_work()` and `pump_work()`.

**Behaviour change:** none.

**Done when:** a client that sends 20,000 commands in one write gets every reply. The existing check in `tests/s3_test.py` sends 3,000, which fits in one turn, so it no longer reaches this path; raise it. Deep-pipeline throughput is not lower.

**Files:** `src/server/server.*`, `src/io/event_loop.*`, `main.cpp`, `tests/s3_test.py`, `README.md` (the `io_uring` section).

## Phase 2: One thread

### SOLO-4: Serve `/metrics` from the event loop

**Why:** the smallest thread, so the coroutine type arrives with little else around it.

**Do:**
1. `io::Task<T>` in `src/io/task.h`: a coroutine that starts when awaited and resumes whoever awaits it, plus `io::spawn()` for jobs that never end. An exception that leaves one ends the process, as it does with a thread today.
2. `EventLoop` gets `accept(fd)`, `poll(fd, events, timeout)` and `sleep_until(time)`. A poll and its timeout are two linked entries, so both must fit in the queue: submit first if they do not.
3. The body of `prometheus_thread()` becomes a coroutine: same port and messages, same 1 s limits, still one scrape at a time, because `fit_fd_limit()` reserves descriptors for one.
4. `tests/solo_test.py` counts the entries of `/proc/<pid>/task` that are not `iou-wrk-*`.

**Behaviour change:** a scrape that arrives while startup replays the AOF is answered after the replay, instead of at once with half-filled counters.

**Done when:** 6 threads; `sec8_metrics` passes unchanged; an idle connection on port 9090 does not delay a `PING`; the ASan and UBSan build is clean with GCC 13, which CI uses. The prototype was only built with GCC 15. If GCC 13 miscompiles a coroutine, CI moves to GCC 14.

**Files:** `src/io/task.h` (new), `src/io/event_loop.*`, `src/server/metrics.*`, `main.cpp`, `tests/solo_test.py` (new), `tests/run_all.sh`, `README.md` (minimum compiler versions: coroutines need newer ones than the GCC 10 and Clang 10 it names; the exact versions are checked in this step).

### SOLO-5: Fsync the AOF through the ring

**Why:** the AOF's mutex and condition variable exist only for this thread.

**Do:**
1. `sync_worker()` becomes a coroutine with the same bookkeeping: note the generation and the offset, sync, then mark them durable or count the failure.
2. It syncs a duplicate of the descriptor and closes it after the completion, never before (rule 3; measured above).
3. Delete `mutex_`, `sync_cv_`, the thread, and the metrics `db_aof_append_lock_wait_us` and `db_aof_append_lock_waits_slow`, which have nothing left to measure.
4. `always` keeps its `fdatasync` on the command thread: there, the reply waits for the disk by definition.

**Behaviour change:** the first write after a quiet period is synced within the interval instead of at once. The promise of `everysec` is the same. The two metrics disappear.

**Done when:** 5 threads; `tests/s18_test.py` passes; `sec_failed_sync` passes with the same assertions, its preloaded library failing the fsyncs queued in the ring instead of `fdatasync()` (tried on a small program, it works); a new test runs `REWRITEAOF` in a loop with a 1 ms sync interval and never gets `-MISCONF`, which a descriptor closed too early would cause.

**Files:** `src/storage/aof_manager.*`, `src/io/event_loop.*`, `src/core/database.*`, `src/server/metrics.*`, `main.cpp`, `tests/stab_test.py`, `tests/solo_test.py`, `tests/fuzz_commands.cpp` and `.github/workflows/ci.yml` (the fuzz job links `liburing` from here on), `README.md`.

### SOLO-6: Write snapshots through the ring

**Why:** finding 6, and one thread less per image.

**Do:**
1. `SnapshotManager::write_image()` becomes a coroutine: sync the cold file, write the 1 MB chunks (a short write continues where it stopped), sync, rename, sync the directory. Each chunk's checksum is computed right before its write, so that work is spread over iterations too. The test delay becomes a timer.
2. `EventLoop` gets `yield()`. It resumes after the replies of the next iteration and returns how long the loop was busy meanwhile, which is what the share rule needs.
3. `checkpoint_step()` becomes a coroutine that goes through the rooms one by one. Its nine members become local variables, except one flag for `INFO` and `REWRITEAOF`. If the watchdog holds a room's lock, the coroutine sleeps briefly and tries again; it never waits for the lock on the loop.
4. The checkpoint that startup needs after an old or corrupt AOF runs the loop until it is done, before the server listens.

**Behaviour change:** none.

**Done when:** 4 threads; `s8`, `s14` and `persist` pass, `persist` also with `SOMNIUM_SNAPSHOT_DELAY_MS=100` and `500`; the longest pause with 1,000,000 keys is not above the 6.9 ms of PER-11.

**Files:** `src/core/persistence.cpp`, `src/core/database.*`, `src/storage/snapshot_manager.*`, `src/io/event_loop.*`, `tests/solo_test.py`, `.github/workflows/ci.yml`, `README.md`.

### SOLO-7: Put idle rooms to sleep from the loop

**Why:** finding 2.

**Do:**
1. Every 5 s, a coroutine looks for idle rooms with the conditions of `hibernate_inactive_rooms()`. It marks one `Hibernating` and saves it exactly as a checkpoint does, with the code of SOLO-6.
2. A command for that room sets it back to `Active` and runs at once. The room then stays awake, and the snapshot it just got is still valid.
3. If nobody came, the room is dropped from RAM: its maps move into the coroutine, so the room is asleep immediately, and their records are freed 1,024 at a time.
4. Only one image exists at a time: an idle room is skipped while a checkpoint runs, and a checkpoint that starts meanwhile waits for that one room.
5. A failed save leaves the room active, logs what it logs today, and does not count as a failed checkpoint.

**Behaviour change:** no client waits for a room that is going to sleep. While one is being saved, `ROOM.HIBERNATE` on it and `COMPACT` answer `checkpoint in progress`, as they do during a checkpoint. Saving an idle room needs as much extra RAM as the room, also as in a checkpoint; today it is written in pieces of 64 KB.

**Done when:** with a snapshot delay of 1.5 s, a `GET` in the room being put to sleep and a `PING` from another client both take under 100 ms (1,486 and 1,436 ms on `main`), and the key is found; `hib`, `s4`, `s5` and `s18` pass; no pause above 10 ms while a room of 1,000,000 keys goes to sleep.

**Not in this step:** skipping the write for a room that has not changed. The previous plan deferred it, and it needs care: a room that was never saved has no snapshot to fall back on, so waking it would fail as unreadable (`SnapshotManager::wakeup_room()`).

**Files:** `src/core/rooms.cpp`, `src/core/persistence.cpp`, `src/core/database.*`, `src/server/watchdog.cpp`, `tests/solo_test.py`, `README.md`.

### SOLO-8: Expire keys between commands and drop the watchdog

**Why:** the last job of the watchdog.

**Do:**
1. `clean_expired_keys()` becomes part of the 5 s coroutine of SOLO-7: still 1,024 buckets at a time, with a `yield()` between them instead of an unlock and a sleep of 100 us.
2. Delete `src/server/watchdog.{h,cpp}`.

**Behaviour change:** none.

**Done when:** 3 threads; `sec_incremental_expiry` passes; the probe of STAB-3 shows no pause above 10 ms (3.6 ms then).

**Files:** `src/core/commands.cpp`, `src/core/database.*`, `src/server/watchdog.*` (deleted), `main.cpp`, `CMakeLists.txt`, `tests/solo_test.py`, `README.md` (project structure).

### SOLO-9: Stream room snapshots to peers

**Why:** finding 7. Loading 1,000,000 keys takes 435 to 870 ms, which would become a pause for every client in SOLO-10. This step still runs on the replicator's thread, so it can be tested on its own.

**Do:**
1. Take the reading of one entry out of `SnapshotManager::parse()` into a function that works on a window of bytes and can answer "need more", like `resp::parse()`. `parse()` becomes a loop over it.
2. The replicator reads the snapshot in windows of 1 MB, twice: once to verify the checksum, once to send. It opens the snapshot and its cold file first and keeps both open, so a checkpoint that replaces them changes nothing. If the cold file is already gone, it starts again with the newer snapshot, once, as today.
3. It asks for the room (`ROOM`) before it opens the snapshot, so a refusal costs one round trip instead of a full load.

**Behaviour change:** during a resync a peer can receive a key twice, and keeps the newer version as always. A room in which this node has written nothing is woken at the peer too.

**Done when:** sending a 200 MB room to a new peer raises the sender's RSS by less than 32 MB, where `main` needs the size of the room; the resync tests in `tests/persist_test.py` pass; `fuzz_snapshot` also feeds every input in small windows and gets the same result as in one piece.

**Files:** `src/storage/snapshot_manager.*`, `src/storage/replicator.*`, `tests/persist_test.py`, `tests/fuzz_snapshot.cpp`.

### SOLO-10: Replicate from the event loop

**Why:** the last threads. Needs decision D3.

**Do:**
1. Each worker becomes one coroutine per peer, with a `co_await` at every wait: the pause between batches, connect, the TLS handshake, send, receive. Sockets stay non-blocking, and every wait keeps the 2 s limit of today.
2. The AOF, snapshots and cold files are read through the ring, because an old segment may no longer be in the page cache.
3. Building a batch yields after every 256 KB of AOF, and encrypting it after every 256 KB of output. All peers together get at most as much time as the commands before them took, and always at least one slice.
4. A resync takes the list of rooms from the registry instead of opening every snapshot file.
5. A peer given by name is looked up as decided in D3.

**Behaviour change:** replication uses the command thread's time. A replicated `SET` costs 1.7 to 2.0 times the CPU with one peer, so the highest write rate of such a node drops to about 50 to 60% of today's, and further with every peer. A node without peers does not change.

**Done when:** 1 thread; `s10` to `s13`, `sec16_tls_replication` and the resync tests pass; a peer that never answers delays neither the other peer nor a `PING` by more than 20 ms.

**Measure:** the highest `SET` rate with 0, 1 and 2 peers, with and without TLS, and how long a peer needs to catch up (today 1.8 s for 1.0 s of load at full speed).

**Files:** `src/storage/replicator.*`, `src/io/event_loop.*`, `src/core/database.*`, `main.cpp`, `tests/solo_test.py`, `README.md`.

## Phase 3: No locks

### SOLO-11: Delete the locks

**Why:** finding 1. With one thread they protect nothing.

**Do:**
1. Delete the six mutexes that are left (`rooms_mutex`, `room_mutex`, `client_mutex`, `ps_mutex`, `pool_mutex`, `peers_mutex`), every guard, and the branches for a room that is locked by someone else.
2. Replace the contract in `room.h` with the [rules above](#rules-that-replace-the-lock-contract).
3. `publish()` keeps its copy of the subscribers. It was made because of the lock, but a slow subscriber can still be disconnected during the delivery.
4. Replace the `tsan` job with the thread count of `tests/solo_test.py`, which is now exactly 1. If branch protection requires `tsan`, it has to be removed there first.

**Behaviour change:** none.

**Done when:** `src` and `main.cpp` contain no mutex; CPU per command is lower, about 9% together with SOLO-12.

**Files:** `src/core/*`, `src/server/metrics.cpp`, `.github/workflows/ci.yml`, `README.md`.

### SOLO-12: Make shared state plain

**Why:** atomics and shared ownership tell the reader that someone else may be looking. Nobody is.

**Do:**
1. Every `std::atomic` becomes a plain value: the metrics, and those in `Database`, `Room`, `AOFManager` and `Replicator`.
2. The registry owns the rooms and hands out `Room&` instead of `shared_ptr<Room>`; rooms are never erased.
3. The test delays that still sleep use `usleep()`, and CI fails if `<thread>`, `<mutex>`, `<shared_mutex>`, `<condition_variable>`, `<atomic>`, `<future>` or `std::async` appears in `src` or `main.cpp`.

**Behaviour change:** none.

**Done when:** the new check passes, and fails when a `#include <thread>` is added.

**Files:** `src/**`, `main.cpp`, `.github/workflows/ci.yml`.

## Phase 4: One job per class

From SOLO-14 on, each step moves the code of one job out of `Database` into its own file and class, with its members, and changes nothing else. Each is done when CI is green with no test changed, the deep pipeline is not slower, and `database.h` no longer mentions the members that moved. A new source file is also added to `CMakeLists.txt` and to the fuzz job, which lists its sources by name.

### SOLO-13: Keep the session with its connection

**Why:** what belongs to one connection is spread over two maps keyed by descriptor (its room in `Database`, its channels in `PubSubManager`) and `resp3_`, a member that says which protocol the current command speaks. A command pays up to two hash lookups and a string copy for it.

**Do:** `Session` in `src/core/session.h` holds the connection's id, room, protocol and channels, and lives in `net::Client`. `execute()` takes a `Session&`. `nil()` and `map_header()` move to it. `client_rooms`, `resp3_`, `set_client_room()`, `get_client_room()` and the per-client map of `PubSubManager` disappear.

**Behaviour change:** none. This is the one step of the phase that changes code instead of moving it.

**Done when:** `s1`, `s3`, `sec` and `fuzz_commands` pass; CPU per command is lower.

**Files:** `src/core/session.h` (new), `src/core/database.*`, `src/core/pubsub.*`, `src/core/rooms.cpp`, `src/net/connection.*`, `src/server/server.*`, `tests/fuzz_commands.cpp`.

### SOLO-14: Give versions and tombstones their own class

`Versions` in `src/core/versions.{h,cpp}`: the HLC clock, the node id, the limit for clocks ahead of ours, peer frontiers, the watermark and the local frontier. It answers three questions: which version does a local write get, is an incoming write stale, and which tombstones can be forgotten. The wall clock with its test offset becomes a small `WallClock` that the parts share.

### SOLO-15: Give records their own class

`Keyspace` in `src/core/keyspace.{h,cpp}`: the record pool and the eviction manager, with `lookup`, `reload`, `insert`, `set_value`, `erase`, eviction after a command, and one slice of expiry. It is the only code that changes the records of a room, so the key count and the resident bytes cannot drift apart. That is a comment in `database.h` today, and becomes a class boundary.

### SOLO-16: Give rooms their own class

`Rooms` in `src/core/rooms.{h,cpp}`: the registry, the rule for names, the limit of three active rooms, `wake`, `activate`, `hibernate`, dropping a room, and the oldest AOF segment that a room still needs. The `ROOM.*` handlers stay with the commands.

### SOLO-17: Take checkpoints out of `Database`

`Checkpointer` in `src/core/checkpointer.{h,cpp}`: saving one room, the checkpoint coroutine, putting idle rooms to sleep, deciding when a checkpoint is due, and releasing AOF segments.

### SOLO-18: Take recovery out of `Database`

`recover()` in `src/core/recovery.{h,cpp}`: the order of startup (list the snapshots, replay, open a new segment, checkpoint if the AOF was old or corrupt) and how one AOF record is applied. It is a function, not a class: it runs once and keeps nothing.

### SOLO-19: Turn command handlers into functions

**Do:** the 18 `handle_*` members become free functions in `src/commands/` (`keys.cpp`, `crdt.cpp`, `admin.cpp`, `pubsub.cpp`) that receive the session, the arguments and the room. The command table stays in one place. What is left of the god class:

```cpp
class Database {
public:
    Database(const Config& cfg, io::EventLoop& loop);
    std::string execute(Session& session, const std::vector<std::string>& args);

    WallClock clock;
    AOFManager aof;
    PubSubManager pubsub;
    Versions versions;        // HLC clock, frontiers, watermark, tombstones
    Keyspace keys;            // records, in RAM and in cold storage
    Rooms rooms;              // which rooms exist and which are awake
    Checkpointer checkpoints; // rooms on disk, AOF segments released
    // two counters for INFO: commands run, start time
};
```

**Done when:** `database.h` has no `handle_`, at most 10 data members and under 100 lines; no `friend` between the parts; the project structure in the README matches.

**Not in this step:** splitting `AOFManager`. It loses its thread and lock in SOLO-5 and has one job, although a long one.

## Decisions

D2 (2026-12-25), D1 (2026-12-26) and D4 (2026-12-28) are decided. D3 is a proposal, not confirmed yet.

| # | Question | Proposal | Alternative | Needed by |
| --- | --- | --- | --- | --- |
| D1 | May the kernel use its own workers for our disk operations? | **Decided: yes.** They run no code of ours, and touch only the file and the buffer handed to them (rule 3) | No: every `fdatasync` runs on the loop, and all clients wait for the disk once per second | SOLO-5 |
| D2 | Does replication move to the loop too, at the cost given in SOLO-10? | **Decided: yes**, because one thread is the goal. If the write rate of replicated nodes matters, the first item under Deferred is the way to win some of it back | Keep one I/O thread per peer. All later steps still work, but a mutex and a few atomics stay, and "one thread" holds only without peers | SOLO-10 |
| D3 | How is a peer given by host name looked up? The lookup blocks | Only when there is no address yet or the last connection failed, limited to about 1 s. Numeric addresses never block | Accept only numeric addresses in `SOMNIUM_PEERS`, which breaks existing setups | SOLO-10 |
| D4 | Does an explicit `ROOM.HIBERNATE` still block until the room is on disk? | **Decided: yes**, as today: `+OK` means that it is saved | Pause only the client that asked. It needs commands that can wait, see Deferred | SOLO-7 |

## Deferred

Not needed for the objectives; add them when a measurement asks for them.

- **Encode a replicated write once, from memory, for all peers.** Today every peer reads the AOF back, parses it and encodes it again. **When:** the write rate measured in SOLO-10 is too low for a real setup.
- **Commands that can wait** without blocking other clients: waking a large room, `ROOM.HIBERNATE`, `COMPACT`, `always`. **When:** one of the pauses listed at the top hurts someone.
- **The `fdatasync` at a segment change through the ring.** **When:** about 40 ms at the start of a checkpoint matters.
- **`IORING_SETUP_SINGLE_ISSUER` and `IORING_SETUP_DEFER_TASKRUN`.** Possible once a single thread uses the ring, and they need kernel 6.1. **When:** after SOLO-12, if a benchmark shows a gain.
- **A faster snapshot checksum.** 1 ms per MB is fine in slices, and changing it means a new snapshot format.
- **Splitting `AOFManager`** into format, segments and recovery. **When:** the next change of the AOF format.
