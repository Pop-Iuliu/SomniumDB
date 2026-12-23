# Persistence Progress

A step-by-step plan to stop the restart from costing O(dataset). Today the AOF is the only complete copy of the data, so every start replays all of it. After this plan, each room's snapshot is a real checkpoint, the AOF is a write-ahead log (WAL) that covers only what the checkpoints do not, and a start reads the log tail and loads only the rooms that have records in it.

All steps are done (PER-1 to PER-11).

## Objectives

1. **A restart costs what is resident, not what is stored.** Startup work is bounded by the log since the last checkpoint and by the rooms that were active (at most 3, within `SOMNIUM_MAXMEMORY`). Sleeping rooms and cold values are not read.
2. **No acknowledged write is lost on the way.** Every step leaves `main` correct and restartable, including from a data directory written by the previous step.
3. **Fewer mechanisms at the end than at the start.** The fork, the AOF rewrite, the tail copy and the full resend after each rewrite all disappear.

**What this does not promise:** a room is still loaded whole. If all the data sits in `default` with no memory limit, a restart still loads all of `default`, from a snapshot instead of by replay. Bounding that means loading values on demand (see [Deferred](#deferred)).

## Ground rules

- **One step, one commit, one pull request.** Branch from the latest `origin/main`; when a step is merged and CI is green, set its status to `DONE`, add the PR number, and note anything that changed from the plan.
- **Moves and edits never share a commit.** If a step needs code moved first, the move is a separate commit in the same pull request.
- **Every step ships with a test that fails on `main`.** New tests go in `tests/persist_test.py` (registered in `tests/run_all.sh` by PER-1). A path that cannot be triggered without root says so in the pull request.
- **Every step proves continuity.** Kill the server with `SIGKILL`, restart, and check that every acknowledged write is present and every deleted key stays deleted, including keys in cold storage and in sleeping rooms.
- **Performance is reported before and after**, on a Release build, with the probe in a separate process.
- **CI is the gate.** All four jobs green.

## Status

| Step | Title | Phase | Status |
| --- | --- | --- | --- |
| PER-1 | Replay clears the tombstone of a key written again | 1. Prerequisites | DONE (#55) |
| PER-2 | A room wakes completely or not at all | 1. Prerequisites | DONE (#56) |
| PER-3 | A cold read error is not a missing key | 1. Prerequisites | DONE (#57) |
| PER-4 | Recovery never damages or misreads the AOF | 1. Prerequisites | DONE (#58) |
| PER-5 | A refused `ROOM` stops the replication batch | 1. Prerequisites | DONE (#60) |
| PER-6 | Split the AOF into segments | 2. Format | DONE (#61) |
| PER-7 | Cold files, cold index and tombstones belong to the room | 2. Format | DONE (#63) |
| PER-8 | Snapshots become checkpoints | 2. Format | DONE (#63) |
| PER-9 | Segment retention and full resync for peers | 3. Switch | DONE (#64) |
| PER-10 | Checkpoints replace the AOF rewrite | 3. Switch | DONE (#65) |
| PER-11 | Checkpoint a room in slices | 3. Switch | DONE (#66) |

The order matters. The prerequisites fix places where the full AOF currently hides a bug; once old log is deleted, those bugs lose data. PER-9 must precede PER-10, because PER-10 removes the file that brings a lagging peer up to date. The restart improves in two stages: PER-8 stops loading sleeping rooms, and PER-10 stops reading the whole history.

## Current state

From a code review of `main` at `be9f853` (2026-12-16). The findings were read from the code and traced by hand, not reproduced; each step's test is the reproduction.

| # | Finding | Where | Step |
| --- | --- | --- | --- |
| 1 | Startup replays the whole AOF, activates every room it mentions and loads its snapshot, even rooms that were asleep. Measured in STAB-1: 1.45 s for a 215 MB AOF, 4.42 s with a 20 MB memory budget | `Database::replay_record` | PER-6 to PER-10 |
| 2 | Replay's `put` does not clear the tombstone left by an earlier `DEL`, and the rewrite writes tombstones after values. With peers: `SET`, `DEL`, `SET`, restart, rewrite, restart loses the key | `persistence.cpp:71`, `:161` | PER-1 |
| 3 | An unreadable or corrupt snapshot wakes the room empty and writable, and the next rewrite saves it empty | `rooms.cpp:35` | PER-2 |
| 4 | The rewrite child renames a corrupt snapshot, so the next rewrite finds none and drops the room | `snapshot_manager.cpp:153` | PER-2 |
| 5 | The rewrite child reads the current snapshot files but the fork-time cold index. A key evicted from a room that woke and slept again during the rewrite is in neither | `persistence.cpp:55` | PER-2, then gone in PER-10 |
| 6 | A failed read from `cold.bin` answers as if the key were absent, and its old value can return later | `eviction_manager.cpp:114` | PER-3 |
| 7 | Recovery treats a read error as the end of the file and truncates there; a large `MSET` writes a record its own parser rejects; a reopened AOF has a wrong size; a failed startup rewrite is ignored | `aof_manager.cpp:350`, `:465`, `:119`, `database.cpp:38` | PER-4 |
| 8 | When a peer refuses `ROOM`, the writes that follow land in the previously selected room, and the frontier still advances, so the retry is dropped as stale | `replicator.cpp:215`, `:262` | PER-5 |
| 9 | A rewrite forgets deletes and expiries that a lagging peer has not received, and makes every peer receive the whole dataset again | `persistence.cpp:71`, `replicator.cpp:170` | PER-6, PER-9 |

## Design

### Is a WAL enough?

No. A log alone always has to be replayed from the beginning. What bounds a restart is a checkpoint that makes old log unnecessary. Three things are needed besides the log, because today they survive a restart only by being rebuilt from the AOF:

| State | Today | After this plan |
| --- | --- | --- |
| Values and index of evicted keys | `cold.bin` is truncated at startup | durable cold file per room; the snapshot holds the index (PER-7, PER-8) |
| Tombstones and the watermark | RAM only | in the snapshot of their room (PER-8) |
| The list of rooms, and the clock | observed during replay | snapshot files; clock in each segment's header (PER-8, PER-6) |

### How it fits together

- **Position.** A position in the log is `(segment number, byte offset)`. It is the LSN of "Pasul 3", but it is implicit, so AOF records do not change format.
- **A new segment at every start.** After a power loss the log can end before a position that a snapshot already stores. New records always go to a higher segment number, so they can never be mistaken for records the snapshot contains.
- **Checkpoint.** A snapshot holds a room's resident records, its cold index, its tombstones and the position it covers. Hibernation already writes one. PER-10 adds checkpoints of active rooms, without evicting them.
- **Recovery.** For each record: if its room's snapshot covers the position, skip it; otherwise load the room and apply it. Records carry the resulting state, so applying a contiguous tail in order over a snapshot taken inside that tail gives the right result. No version comparison is needed.
- **Deleting log.** Each active room remembers the position of its first record not yet covered. Segments that end before the minimum of these, and that no peer still needs, are deleted, oldest first.
- **No manifest.** Segment numbers in the file names give the order, and deletion goes oldest first, so the directory listing already is the manifest.

### Alternatives considered

| Alternative | Why not |
| --- | --- |
| Redis 7 multi-part AOF alone (base + increments) | Removes the tail copy and the full resend, but the base is still the whole dataset. It is used as the intermediate state in PER-6 |
| Parallel or faster replay | A constant factor; still O(dataset) |
| Log as storage, as in Bitcask: values stay in the log, RAM holds an index | Attractive, since cold storage would disappear, but it rewrites rooms, eviction and replication together, and the index is still O(keys) at startup |
| An embedded engine (RocksDB, SQLite) | Replaces rooms, cold storage and the AOF instead of fixing them |
| `mmap` of the dataset | No control over write order, so no guarantee that the log reaches the disk first |
| Version comparison during replay (the AOF as a CRDT) | Not needed while the tail is replayed in order. It would also make replay depend on tombstones that have been collected |

## Phase 1: Prerequisites

### PER-1: Replay clears the tombstone of a key written again

**Why:** finding 2. PER-8 writes tombstones to disk, which would make a wrong one permanent.

**Do:** call `clear_tomb` in the `put` lambda of `apply_record`, as live `SET` and `CRDTMERGE` do. Create `tests/persist_test.py` and register it.

**Done when:** with `SOMNIUM_PEERS` set, `SET k`, `DEL k`, `SET k`, restart, `REWRITEAOF`, restart returns the last value; a key whose last write is a `DEL` stays deleted.

**Files:** `src/core/persistence.cpp`, `tests/persist_test.py`, `tests/run_all.sh`.

**Done (#55):** as planned. The test also covers `MSET` after a `DEL`.

### PER-2: A room wakes completely or not at all

**Why:** findings 3, 4 and 5. Decision D4.

**Do:**
1. `wakeup_room` returns one of three results: loaded, no snapshot, or unreadable. It never renames or prints; the caller logs. The file stays in place.
2. `activate` refuses an unreadable room and leaves it `Sleeping`. Its commands get `-ERR room snapshot unreadable`; other rooms are unaffected.
3. During replay the unreadable snapshot is skipped, as today, because the AOF still holds the full history. PER-8 changes this.
4. `hibernate` refuses while a rewrite child is running, which closes finding 5 until PER-10 removes the child.

**Behaviour change:** a corrupt snapshot gives an error instead of an empty room, and it is no longer renamed to `.corrupt.<ts>`. During a rewrite, rooms do not hibernate, so `-ERR ROOMS FULL` can last until the rewrite ends.

**Done when:** a corrupted `room_x.bin` makes commands in `x` fail while `default` works, two `REWRITEAOF`s in a row do not lose `x`, and a restart recovers it from the AOF. A key evicted from a room that wakes during a slow rewrite is present after a restart.

**Files:** `src/storage/snapshot_manager.*`, `src/core/rooms.cpp`, `src/core/persistence.cpp`, tests that expect `.corrupt` snapshots.

**Done (#56).** Changed from the plan: the rewrite check sits in the two callers of `hibernate`, not in `hibernate` itself. `ROOM.HIBERNATE` answers `-ERR AOF rewrite in progress, room stays active`, and the watchdog skips the room without logging a failure. `activate` returns the RESP error instead of a bool. `rewrite_child_` became atomic, since the watchdog reads it, and is set while the room locks taken for the fork are still held, so no hibernation fits between the fork and the store.

### PER-3: A cold read error is not a missing key

**Why:** finding 6. After PER-10, the cold file is the only copy of those values.

**Do:** `EvictionManager::take` reports a failed read separately from an absent key. The simplest path is an exception caught in `execute_in_room`, which answers `-ERR cold storage read error`; every handler then stops before it changes anything for that key.

**Behaviour change:** commands on an unreadable cold key fail instead of returning nil.

**Done when:** with `cold.bin` truncated under a running server, `GET`, `SET` and `DEL` on an evicted key return the error, and no command returns an older value afterwards.

**Not in this step:** undoing the first keys of a multi-key command that fails on a later one.

**Files:** `src/storage/eviction_manager.*`, `src/core/commands.cpp`.

**Done (#57):** as planned, with a dedicated `EvictionManager::ReadError`. During replay it is not caught, so a cold read error stops the start.

### PER-4: Recovery never damages or misreads the AOF

**Why:** finding 7.

**Do:**
1. Tell a read error from the end of the file, and an AOF that cannot be opened from one that does not exist. In both error cases, refuse to start and leave the file untouched.
2. Let the AOF readers (recovery and replicator) accept the 5 tokens that `encode` adds over the network's argument limit.
3. Set `size_` and `base_size_` from `fstat` wherever the file is opened.
4. Refuse to start if the startup rewrite of a legacy or corrupt AOF fails, and rename the corrupt file only after the rewrite succeeded.

**Behaviour change:** the server refuses to start in cases where it used to start with partial data.

**Done when:** an `MSET` of 524,287 pairs survives a restart; `REWRITEAOF` after a startup with a read-only AOF keeps every key; a corrupt AOF with `appendonly.aof.tmp` as a directory stops the start and leaves the AOF as it was.

**Files:** `src/storage/aof_manager.*`, `src/core/resp.h`, `src/core/database.cpp`, `src/storage/replicator.cpp`.

**Done (#58).** Changed from the plan: `replicator.cpp` is untouched, because both AOF readers go through the 4-argument `resp::parse`, which now allows `kMaxRecordArgs`; the network keeps `kMaxArgs`. The sizes are set in `open_locked`, the one place every reopen goes through. The corrupt file is kept as `.corrupt.<ts>` through a hard link made just before the rename of the rewrite, so a crash in between still leaves the AOF in place. A refused start exits with code 1. The read error is triggered without root by an `appendonly.aof` directory (`read` fails with `EISDIR`); the read-only and mode 000 cases are skipped as root. A follow-up commit in the same PR made the test check the refusal message, since a port still in use also made the server exit.

### PER-5: A refused `ROOM` stops the replication batch

**Why:** finding 8. The full resync in PER-9 visits every room, so it would hit this constantly.

**Do:** end a batch where the room changes, and wait for the `+OK` to `ROOM` before sending that room's writes. Send `REPLFRONTIER` only once everything before it has been acknowledged.

**Done when:** with the peer's three room slots taken, writes to a fourth room never appear in another room on the peer, and they arrive after a slot frees up.

**Measure:** replication throughput with one room and with alternating rooms, since each room change now costs a round trip.

**Files:** `src/storage/replicator.cpp`, `tests/persist_test.py`.

**Done (#60):** as planned. Measured on the catch-up of 20,000 `SET`s: 0.26 s before and after with one room; 0.27 s before and 3.94 s after with two rooms alternating on every write, since each room change now waits for the peer. PER-9 visits every room, so its resync must send one room at a time.

## Phase 2: Format

### PER-6: Split the AOF into segments

**Why:** the log must be deletable from its old end. This step also removes the tail copy and the full resend after each rewrite (finding 9).

**Do:**
1. Write to `appendonly.<n>.aof`. Open a new segment at every start and at every rewrite, only with nothing pending, after an `fdatasync` of the old one; sync the directory before the first write.
2. The segment header becomes version 4 and adds the HLC clock at creation. Recovery observes it, so versions stay ahead of history that has been deleted.
3. A rewrite rotates to `n+1`, and its output becomes `appendonly.<n>.base.aof`, which replaces every segment up to `n`. Recovery starts at the newest base and ignores older files. `append_tail` disappears.
4. An existing `appendonly.aof` is read as segment 0, so there is no separate migration.
5. The replicator's saved position becomes `(segment, offset)`. If its segment is gone, it restarts at the newest base.
6. A torn tail is accepted only in the newest segment. Anywhere else it is corruption. A missing number in the sequence refuses the start.

**Behaviour change:** new file names. An older binary cannot read them, so a downgrade needs a copy of the data directory taken before the upgrade.

**Done when:** a data directory from `main` starts and keeps every key; `SIGKILL` between any two of rotation, base rename and deletion loses nothing and revives nothing; a peer that is up to date receives nothing again after a rewrite.

**Files:** `src/storage/aof_manager.*`, `src/core/persistence.cpp`, `src/storage/replicator.*`, `README.md`, tests that name `appendonly.aof`.

**Done (#61).** Changed from the plan: file names and their order live in a new `src/storage/aof_files.h`, shared by the AOF manager and the replicator. The saved position is `<file name> <offset>`, because a peer can also be inside a base file; an old `inode offset` state restarts from the beginning, so each peer receives the whole log once after the upgrade. The replicator keeps its current file open, so a peer that is mid-segment during a rewrite finishes it. After a failed write the partial record is cut when the segment is reopened, so an append no longer waits for a rewrite. A segment that cannot be created at startup is created at the first write. The crash points are tested by rebuilding each on-disk state from real files, not by timing a `SIGKILL`.

Measured in Release: startup with 1,000,000 keys 0.775 s before and 0.803 s after, within noise; pipelined `SET` unchanged. `REWRITEAOF` answers in 42 ms instead of 2.7 ms right after 300,000 `SET`s, most likely because the `fdatasync` before the new segment runs on the command thread. PER-10 rotates in the same way, so it has the same pause.

### PER-7: Cold files, cold index and tombstones belong to the room

**Why:** a room's checkpoint must be able to name its cold values, and be written under that room's lock alone. Today the index and tombstones are global and belong to the command thread, while hibernation runs on the watchdog. Decision D2.

**Do:**
1. Replace `cold.bin` with one file per room, `room_<name>.<generation>.cold`. Move the index, file sizes and descriptor into `Room`, under `room_mutex`; the descriptor is open only while the room is active.
2. Compaction works on one room and writes the next generation.
3. Move the tombstones into `Room`. Make the watermark atomic, since hibernation will read it.
4. Cold files are still emptied at startup and rebuilt by replay, and sleeping rooms keep their index in RAM. PER-8 changes both.

**Behaviour change:** automatic compaction looks at one room's garbage, so its pause is shorter, but the 64 MB minimum now applies to each active room.

**Done when:** the existing eviction, compaction, tombstone and hibernation tests pass with only file names changed, and TSan is clean with hibernation, eviction and `CRDTDEL` running together.

**Files:** `src/storage/eviction_manager.*`, `src/core/room.h`, `src/core/crdt.cpp`, `src/core/rooms.cpp`, `src/core/persistence.cpp`.

**Done (#63).** Added to the plan: replay keeps at most one cold file open, since it activates every room and could run out of descriptors. Nothing is compacted during an AOF rewrite, because the child opened the files of sleeping rooms by name (gone with the child in PER-10). Collecting tombstones skips a room that is busy writing its snapshot, so `REPLFRONTIER` never waits for that I/O.

### PER-8: Snapshots become checkpoints

**Why:** this is the first half of finding 1. A sleeping room's snapshot already contains everything; it only has to say so.

**Do:**
1. Snapshot version 3: covered position, watermark, resident records, cold generation and index, tombstones, and a checksum over the whole file. Version 2 is still read, as covering position 0 with no cold index.
2. `append` publishes the position after its record in an atomic. `hibernate` reads it under the room lock, syncs the cold file, then writes the snapshot. The sleeping room drops its cold index and tombstones from RAM.
3. At startup, list `room_*.bin`, read each header, and register the rooms as `Sleeping`. Then read the log and skip every record its room's snapshot covers.
4. Cold files named by a snapshot are no longer emptied. When a room loads, other generations of its cold file are deleted. During compaction the old generation stays until a snapshot names the new one.
5. A room whose snapshot is unreadable is refused at startup as well, and its log records are kept.

**Behaviour change:** sleeping rooms are not loaded at startup. The tombstone and cold-size metrics count active rooms only.

**Done when:**
- with 50 sleeping rooms, a restart loads none of them, and every key reads back, including evicted ones, with TTL and version;
- deletes made just before hibernation still beat an older `CRDTMERGE` after a restart;
- one flipped byte anywhere in a snapshot is detected;
- `SIGKILL` during hibernation and during compaction loses nothing;
- startup time for 10 and for 100 sleeping rooms is in the pull request.

**Files:** `src/storage/snapshot_manager.*`, `src/core/rooms.cpp`, `src/core/persistence.cpp`, `src/storage/eviction_manager.*`, fuzz targets for the new format.

**Done (#63),** in the same pull request as PER-7. Added to the plan: the header has its own checksum, so startup can trust the position without reading the whole file. If the log is gone but snapshots remain, segment numbers continue after the ones they name, otherwise new records would look covered and be lost; a log older than the snapshots stops the start. `COMPACT` covers active rooms only.

Measured in Release, PER-7 against PER-8, 2,000 keys per room: startup with 10 sleeping rooms 19.4 ms before and 9.1 ms after, with 100 rooms 132 ms and 32.5 ms (RSS 48 MB and 8 MB). Hibernating a room takes about 4.4 ms instead of 3 ms. `SET`, `GET` and `COMPACT` are within noise.

## Phase 3: Switch

### PER-9: Segment retention and full resync for peers

**Why:** finding 9 and decision D3. After PER-10 the log is no longer a full copy, so a new or lagging peer needs another source.

**Do:**
1. Each replication thread publishes the oldest segment it still needs. Those segments are kept while the retained log is under `SOMNIUM_REPL_BACKLOG_BYTES` (proposed default 256 MB). Above it, they are deleted, with one log line.
2. When a peer's segment is gone, resync from files: pin the oldest remaining segment, send this node's own records and tombstones from every room snapshot and its cold file, then continue from the pinned segment. Every write is in a snapshot or in the pinned log, and merges are idempotent.
3. The replication thread does this alone, through open descriptors. If a snapshot's cold generation was deleted before it could be opened, read that room again.

**Known limit:** a resync cannot express a delete whose tombstone was already collected. A peer that fell behind the backlog must be emptied before it rejoins; the log line says so, and so must the README.

**Done when:** a peer stopped for less than the backlog receives only the difference, deletes included; an empty peer converges to the same data, evicted keys and sleeping rooms included; a dead peer does not grow the disk beyond the limit.

**Measure:** resync time with many rooms. A peer has 3 active slots and frees one after 10 idle seconds, so this may be slow. It is also true today after every rewrite.

**Files:** `src/storage/replicator.*`, `src/storage/aof_manager.*`, `src/config.*`, `README.md`.

**Done (#64).** Changed from the plan: when the backlog is full, only the oldest segments are deleted, not all of them, and kept segments are deleted as soon as every peer has received them. Records that a sent snapshot covers are skipped in the log, except deletes, whose tombstone may already have been collected. If a snapshot stays unreadable after a second read, only that room's log records are sent. A corrupt or legacy log is never kept for peers.

Measured: resync of an empty peer takes the same as before, 1.4 s for 1 room with 300,000 keys and 75 s for 12 rooms, limited by the peer's 3 active slots.

### PER-10: Checkpoints replace the AOF rewrite

**Why:** the second half of finding 1. Decision D1.

**Do:**
1. When the log since the last checkpoint passes `SOMNIUM_AOF_REWRITE_MIN_BYTES` and the size of the last checkpoint, rotate the segment and queue the active rooms that have uncovered records. `REWRITEAOF` does the same on demand.
2. One room at a time: between two commands, after the flush, the event loop serializes the room into memory. A background thread syncs the cold file, writes and syncs the snapshot, and renames it. The room stays active.
3. While its image is being written, that room neither hibernates nor compacts, so an older image cannot replace a newer snapshot.
4. When the last image is on disk, delete the segments nobody needs. A failed checkpoint deletes nothing, and the next attempt waits for the log to grow by the minimum again.
5. Remove the fork, `dump_state`, `discard_active_snapshots` and the writing of base files. A base left by PER-6 is read as an ordinary segment. Legacy and corrupt logs end in a checkpoint of every room at startup.

**Behaviour change:** `REWRITEAOF` writes checkpoints instead of a new AOF. Sleeping rooms and cold values are never rewritten. The copied room needs as much extra RAM as its resident data while it is being written.

**Done when:**
- the dataset grows 10 times with the resident data unchanged, and the records replayed at startup stay within the same bound;
- startup time is measured before and after on the STAB-1 dataset (215 MB, with and without the 20 MB budget);
- `SIGKILL` at each stage (serialized, written, renamed, segments deleted) loses nothing and revives nothing;
- log size stays bounded under constant writes to `default`;
- the longest pause while serializing 1,000,000 keys is in the pull request.

**Files:** `src/core/persistence.cpp`, `src/core/rooms.cpp`, `src/storage/aof_manager.*`, `src/storage/snapshot_manager.*`, `main.cpp`, `README.md`, tests of the fork rewrite (`s8`, `s14`, `stab`).

**Done (#65).** Changed from the plan: the log may now start at any segment, so only a gap in the middle refuses the start. While a room's snapshot is unreadable, no segment is deleted; once a checkpoint has deleted segments, a damaged snapshot can no longer be rebuilt from the AOF, so a backup needs the whole directory. The metric `db_aof_base_bytes` became `db_aof_checkpoint_bytes`. The cold index is part of the checkpoint, so its size, and with it the log allowed before the next checkpoint, still grows with the number of cold keys (about 30 bytes each). Two follow-up commits in the same pull request made the new tests independent of disk speed.

Measured in Release after 1,000,000 `SET`s of 100 bytes (205 MB of log), PER-9 against PER-10: startup 0.80 s before and 0.69 s after, with a 20 MB budget 2.36 s and 0.48 s. Log after the load: 70 MB, with the budget 2 MB. Longest pause: 10 ms before and 141 ms after, with the budget 71 ms, so PER-11 was needed.

### PER-11: Checkpoint a room in slices

**Why:** serializing a whole room in one go blocks every client. STAB-3 removed a pause of about 240 ms caused by walking 1,000,000 keys, and PER-10 can bring one of that order back. **Do this step only if PER-10 measures more than 10 ms.**

**Do:**
1. Serialize at most 1,024 buckets per loop iteration. The snapshot's position is the log position where the walk *started*, so every change made during the walk is replayed over it.
2. A key that moves between RAM and cold storage during the walk has no log record. Add it to the image at the two places where that happens, eviction and reload. The last entry for a key wins at load.
3. If the hash table is resized during the walk, start again, since buckets move and keys could be skipped.

**Done when:** no pause above 10 ms with 1,000,000 keys in `default`; a test that writes, deletes, evicts and reloads keys during the walk, then kills the server after the old segments are deleted, finds exactly the acknowledged state.

**Files:** `src/core/persistence.cpp`, `src/storage/eviction_manager.*`, `src/core/database.cpp`.

**Done (#66).** Changed from the plan: one slice per iteration was not enough, because a deep pipeline runs 8,192 commands per iteration and the log grew faster than the copy advanced. The copy gets as much time as the commands before it took, up to 5 ms, or a quarter of their time if they took long. A slice also stops at about 1 MB. RAM, cold index and tombstones are walked in that order, and a resize restarts only the list being walked. At load the last entry wins, and cold storage wins over RAM, so the room fits the memory budget after a crash; expired keys are dropped when a sleeping room wakes. PER-10 builds refuse snapshots with repeated keys.

Measured in Release with 1,000,000 keys, PER-10 against PER-11: longest pause 139 ms before and 6.9 ms after, with a 20 MB budget 74 ms and 2.2 ms. The cost: after a load at full speed, the log peaks at 138 MB instead of 82 MB, and startup takes 0.90 s instead of 0.70 s (0.49 s instead of 0.43 s with the budget). Throughput is within noise.

## Decisions

| # | Question | Decision (2026-12-16) |
| --- | --- | --- |
| D1 | How an active room is checkpointed | The event loop serializes it between two commands and a background thread writes it (variant A of "Pasul 3"). Fork was the alternative: no serialization pause, but it keeps the mechanism behind findings 4 and 5 |
| D2 | How evicted keys survive a restart | A durable cold file per room, with its index in the snapshot |
| D3 | What happens to segments an offline peer has not received | Kept up to a limit, then deleted, and the peer resyncs |
| D4 | What happens when a snapshot is corrupt | Only that room is refused; the file is left untouched |

The default of `SOMNIUM_REPL_BACKLOG_BYTES` is 256 MB, as proposed (PER-9).

## Found by the review, not in this plan

Bugs that this plan neither needed nor fixed. All six were fixed together after PER-11, each with a test that failed before.

| Bug | Fix | Test |
| --- | --- | --- |
| A record over 4 MB made the replicator load and send the whole rest of the AOF | The read buffer doubles until the record fits | `sec_big_record` |
| After a failed `everysec` `fdatasync`, writes were still accepted | Writes get `-MISCONF` until a checkpoint started after the failure succeeds, one attempt per second. Retrying `fdatasync` is not enough: the kernel may already have dropped the pages | `sec_failed_sync` (`stab`) |
| Under `always`, replies were sent even when the AOF `write()` failed (the gap noted in STAB-4) | The server exits without replying, as it already did for `fdatasync` | `sec_always_write_failure` (`stab`) |
| `MSET` with the same key twice gave different values on peers | Only the last value of a key is sent | `sec_mset_repeated_key` |
| A v2 AOF written with lowercase commands was detected as v1, and its data was dropped | Commands are recognized in any case | `sec_old_formats` |
| A huge `SOMNIUM_MAX_CLOCK_OFFSET_MS` overflowed, and every merge was refused | The clocks are subtracted instead of adding the limit | `sec_huge_clock_offset` |

## Deferred

Not needed for the objectives; add them when a measurement asks for them.

- **Values loaded on demand at wake.** The only way to bound the restart of one very large room.
- **Skipping the write when an unchanged room hibernates.** The position makes it easy, but it saves I/O, not restart time.
- **A checkpoint at clean shutdown.** The log tail is already bounded.
- **Fixed-size segments.** One segment per checkpoint cycle is enough.
- **Checksums on AOF records and cold values.** Same exposure as today.
- **Moving replication offsets to a manifest or a database.** Two numbers in a file are enough.
