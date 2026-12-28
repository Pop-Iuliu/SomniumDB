# SomniumDB

> A high-performance, asynchronous in-memory key-value store in modern C++20, powered by Linux `io_uring` and custom memory management.

---

## Overview

**SomniumDB** is a high-performance in-memory key-value store built in C++, inspired by the Redis architecture. It is engineered from the ground up to maximize throughput (**140,000+ unpipelined GET ops/s**, see Benchmarks) and minimize latency by leveraging:

* **Kernel-level asynchronous I/O** via Linux `io_uring`.
* **Pooled record allocation** with a custom fixed-size pool allocator.
* **Cold storage tiering** with an exact `(room, key)` index, LFU eviction via CountMinSketch, and online compaction.
* **One thread for all of the server's code:** commands, background work and replication share one event loop. The kernel's `io_uring` workers wait for the disk.

---

## Key Architectural Features

### Asynchronous I/O (`io_uring`)

The network event loop runs on Linux `io_uring`: socket readiness and new connections complete through Submission and Completion queues shared with the kernel, so one `io_uring_submit_and_wait` call replaces many of the syscalls of an `epoll` loop. The `everysec` `fdatasync` and the snapshots of a checkpoint go through the ring too: a kernel worker (`iou-wrk-<pid>` in `top -H`) waits for the disk, not the event loop. The rest of the disk I/O is plain system calls (see [Group commit](#group-commit)).

### Pool Allocator

Records are allocated from a fixed-size pool (`PoolAllocator<Record, 1024>`): blocks of 1024 slots are carved once and reused through a free list, so creating and deleting keys does not hit `malloc`/`free` for every record. The pool is guarded by its own mutex; requests for more than one object fall back to `operator new`.

### Rooms: Partitions With a RAM Budget

Keys live in rooms (partitions). At most 3 rooms are active in RAM at once; idle rooms hibernate to a validated snapshot after 10 seconds and wake on their next command. The snapshot is made like the one of a checkpoint, in small slices between commands, so it needs about as much extra RAM as the room. No client waits for it, and a command for that room simply keeps it awake. Only an explicit `ROOM.HIBERNATE` blocks until the room is on disk.

* **Explicit lifecycle:** `sleeping -> loading -> active -> hibernating -> sleeping`. The budget is enforced on both creation and wake; a full budget returns a clear `-ERR ROOMS FULL` instead of silently exceeding it. The `default` room is pinned.
* **Checkpoints:** a snapshot stores the position in the AOF it covers, the room's cold index and its delete markers, under a checksum. A restart leaves hibernated rooms asleep and replays only the records their snapshots do not cover. If a snapshot is damaged or missing, only that room is refused (`-ERR room snapshot unreadable`), and the file and the AOF are kept. While the server knows of such a room, it deletes no AOF segment. If no checkpoint has deleted segments yet, the room can be rebuilt from the AOF: stop the server, move `room_<name>.bin` away and start it again. Otherwise restore the snapshot from a backup.
* **Locking contract:** the registry `std::shared_mutex` is always taken before a room's `std::mutex`, never the reverse. Room state and last access are atomics, so `ROOM.INFO` never waits behind snapshot I/O.

### Intelligent Cold Storage & Tiering

When RAM limits are reached, SomniumDB seamlessly shifts cold keys to disk:

* **CountMinSketch Algorithm:** Tracks access frequency to drive an approximate Least Frequently Used (LFU) eviction policy.
* **Exact index:** Each room has its own cold file, `room_<name>.<generation>.cold`, and an in-RAM index of its keys that points at the latest record in it, so a miss never touches the disk and a lookup reads exactly one record. A key lives in RAM or in cold storage, never both, so a deleted key can never resurface from disk.
* **Full fidelity:** Value, absolute expiry and CRDT version travel with the record through eviction and reload.
* **Compaction:** `COMPACT` rewrites only the live records of every active room, each into the next generation of its file; the new file and index are published together, and a failed compaction keeps the old ones. It is refused while a room is being saved, by a checkpoint or because it is idle. A room is also compacted on its own once obsolete records are more than half of its file and at least 64 MB, so each file stays under twice the live cold data plus 64 MB; after a failure it waits until the file has grown by another 64 MB. Clients pause while it runs, longer with more live cold keys (measured: 0.7 to 1.3 s for 632k records of 120 bytes, 0.2 to 0.3 s for 126k records of 1 KB). The generation named by a room's snapshot stays on disk until a newer snapshot replaces it. On restart, a room without a snapshot is rebuilt from the AOF and evicts as it goes, so keys over the memory budget start in cold storage.

### Built-in Observability & Metrics

An embedded HTTP metrics server runs on `127.0.0.1:9090` (`/metrics`; the address is set by `SOMNIUM_METRICS_BIND`). It exports real-time application metrics formatted for direct scraping by Prometheus and visualization via Grafana.

### Commands

| Command | Description |
| --- | --- |
| `GET key`, `DEL key [key ...]` | Read or delete (DEL replies with the number of keys removed); both see keys in cold storage |
| `SET key value [NX\|XX] [EX seconds\|PX milliseconds]` | Conditional and expiring writes, strictly validated; a failed condition replies nil and writes nothing |
| `MGET key [key ...]`, `MSET key value [key value ...]` | Multi-key read and atomic multi-key write (one AOF record); an `MGET` reply over 32 MB is refused with `-ERR reply too large` |
| `EXISTS key [key ...]` | Number of existing keys; repeated keys count each time |
| `EXPIRE key seconds [NX\|XX\|GT\|LT]`, `PEXPIRE key ms [...]`, `PERSIST key` | Set or remove a deadline (Redis 7 options; no deadline counts as infinite); a non-positive TTL deletes the key |
| `TTL key`, `PTTL key` | Remaining lifetime; `-1` persistent, `-2` missing |
| `CRDTMERGE key value timestamp node [expire_at]` | Last-writer-wins merge on `(timestamp, node)`; timestamps are Hybrid Logical Clock values (48-bit ms, 16-bit counter), plain milliseconds are accepted and converted; the optional absolute deadline (ms) travels with the state |
| `CRDTDEL key timestamp node` | Versioned delete (replication); loses against a newer write |
| `REPLFRONTIER node frontier` | Replication heartbeat: every write of `node` up to `frontier` has been delivered |
| `ROOM name` | Select (and wake) a room; names are 1 to 200 bytes without `/` or NUL, since they become file names |
| `ROOMS` | List known rooms |
| `ROOM.INFO name` | State, last access, resident keys and estimated bytes |
| `ROOM.HIBERNATE name`, `ROOM.WAKE name` | Explicit room control |
| `COMPACT` | Compact cold storage; replies with reclaimed bytes |
| `REWRITEAOF` | Start a checkpoint: save every active room with unsaved writes to its snapshot, then delete the AOF segments nobody needs; `INFO` shows progress (also automatic, see below) |
| `SUBSCRIBE channel [channel ...]`, `UNSUBSCRIBE [channel ...]`, `PUBLISH channel message` | Pub/Sub; `PING` and `UNSUBSCRIBE` also work while subscribed |
| `PING [message]`, `ECHO message`, `QUIT` | Connection commands |
| `AUTH [default] password` | Authenticate the connection when `SOMNIUM_PASSWORD` is set; until then only `AUTH`, `HELLO` and `QUIT` are accepted, and a connection that has not authenticated within 10 seconds is closed |
| `HELLO [2\|3 [AUTH user pass] [SETNAME name]]` | Protocol negotiation (and authentication in the same step); `HELLO 3` switches the connection to RESP3 (nulls, maps, Pub/Sub pushes, normal commands while subscribed) |
| `INFO`, `SAVE` | Server status, persistence health |
| `COMMAND` | Replies with an empty array, so clients that probe it at connect time work |

Commands can be sent as RESP arrays or inline (one line split on spaces, with `"..."` and `'...'` quoting as in `redis-cli`, e.g. from `telnet`), so `redis-cli` and `redis-benchmark` work unmodified, in RESP2 or RESP3.

Environment: `REDIS_PORT`, `SOMNIUM_BIND` (IPv4 address to listen on, default `127.0.0.1`; refuses to start on a non-loopback address without a password), `SOMNIUM_PASSWORD` (require `AUTH` from every client; replication peers send it too, so all nodes of a cluster share one password. Like Redis `requirepass`, an authenticated client is fully trusted, including with replication and admin commands), `SOMNIUM_TLS_CERT` and `SOMNIUM_TLS_KEY` (PEM certificate and key; together they make the client port TLS-only and encrypt replication, see [Encrypted transport](#encrypted-transport)), `SOMNIUM_MAXCLIENTS` (maximum simultaneous connections, default 10,000; extra connections get `-ERR max number of clients reached` and are closed. At startup the soft open-file limit is raised to fit it plus the server's own files; if the hard limit (`ulimit -Hn`) is too low, the value is lowered and a warning is printed), `SOMNIUM_MAX_CLIENT_BUFFERS` (bytes all connections may hold in input and output buffers together, default 1 GB; a client whose read or reply would go over it is disconnected. Size it to the host's RAM: each client is also capped at 128 MB of input and 32 MB of pending output, and at 16 KB of each until it authenticates), `SOMNIUM_AOF_SYNC` (`always`/`everysec`/`no`), `SOMNIUM_AOF_SYNC_INTERVAL_MS` (everysec target interval, default 1000; the fsync runs through `io_uring`, so neither commands nor a slow snapshot wait for it. This is not a strict one-second power-loss window: if `fdatasync` overruns, `INFO` and `/metrics` show sync age, pending bytes and overrun count), `SOMNIUM_AOF_SYNC_DELAY_MS` and `SOMNIUM_SNAPSHOT_DELAY_MS` (test-only delays, default 0), `SOMNIUM_MAX_ROOMS` (maximum number of known rooms, default 10,000; a new name beyond it gets `-ERR too many rooms`, existing rooms are unaffected), `SOMNIUM_MAX_KEYS` (keys per room before eviction, default 1,000,000), `SOMNIUM_MAXMEMORY` (global budget in bytes for resident keys and values, estimated; default unlimited), `SOMNIUM_AOF_REWRITE_MIN_BYTES` (a checkpoint starts once the AOF written since the last one passes this size and the size of that checkpoint, default 64 MB), `SOMNIUM_REPL_BACKLOG_BYTES` (how much replaced AOF is kept for peers that have not received it yet, default 256 MB), `SOMNIUM_NODE_ID` (CRDT node id of local writes, default 1), `SOMNIUM_PEERS` (`host:port,...`: replicate local writes and deletes to these nodes as batched CRDT merges, one connection per peer, assuming a symmetric peer list; delete markers are garbage-collected once every peer's frontier has passed them; per-peer phi and lag appear in `INFO` and `/metrics`), `SOMNIUM_MAX_CLOCK_OFFSET_MS` (reject merges whose timestamp is further in the future, default 10 minutes), `SOMNIUM_METRICS_BIND` (IPv4 address of the metrics exporter, default `127.0.0.1`), `SOMNIUM_NO_METRICS`, `SOMNIUM_CLOCK_OFFSET_MS` (shifts the clock, used by expiry tests), `SOMNIUM_TRACE_FD` (debugging: trace the traffic of one client fd, or `-2` for everything).

The AOF is a sequence of segments, `appendonly.<n>.aof`: every start and every checkpoint opens the next one. A checkpoint copies one active room at a time into memory, in small slices between commands (the copy needs about as much extra RAM as the room's resident data), then writes it through `io_uring` as the room's snapshot. When all are on disk, the segments they cover are deleted, oldest first; if one fails, nothing is deleted. Sleeping rooms and cold values are never written again. The covered segments a peer still needs are kept, up to `SOMNIUM_REPL_BACKLOG_BYTES`, oldest deleted first, so a peer that was down for a while receives only what it missed. A new peer, or one that fell behind the kept segments, is sent everything again: each room from its snapshot and cold file, then the AOF. **A peer that fell behind (the log says `a ramas in urma jurnalului pastrat`) must be emptied before it rejoins:** a delete whose marker was already garbage-collected cannot be sent anymore, so the peer would keep the old key. On startup the server replays the remaining segments, skipping what the snapshots cover; if one is missing from the middle, it refuses to start. The snapshots and cold files are part of the data: back up the whole directory, not just the AOF. An `appendonly.<n>.base.aof` from an older version is read too, and the next checkpoint deletes it. An `appendonly.aof` from an older version is read as segment 0. Older versions cannot read the new files, so copy the data directory before upgrading if you may need to go back.

Data files (`appendonly.*`, `room_*.bin`, `room_*.cold`, replication offsets) are created readable by the server's user only. Files created by older versions keep their mode: run `chmod 600` on them once after upgrading.

---

## Project Structure

```text
SomniumDB/
├── main.cpp            # Startup and the main loop
├── src/
│   ├── config.*        # Every environment variable, read once at startup
│   ├── core/           # Database: command table, rooms, key commands, CRDT, persistence,
│   │                   # RESP parser, Pub/Sub, pool allocator, records
│   ├── io/             # The io_uring event loop
│   ├── net/            # Client connections: buffers and limits, TLS, AUTH and HELLO
│   ├── server/         # Client registry and Prometheus exporter
│   ├── storage/        # AOF, room snapshots, cold storage, replication
│   └── utils/          # Count-min sketch for LFU eviction
├── tests/              # Python suites (run_all.sh), C++ unit tests and fuzzers
├── docker-compose.yaml # Prometheus & Grafana stack
└── CMakeLists.txt      # Build configuration (Release by default)

```

---

## Monitoring Stack (Prometheus & Grafana)

SomniumDB includes a ready-to-use Docker environment for real-time observability.

```bash
# Prometheus in Docker scrapes host.docker.internal:9090, which a localhost
# bind does not reach. On Linux, bind the exporter to the Docker bridge address
# (docker network inspect bridge, usually 172.17.0.1): containers reach it, the
# network does not. Where that is not possible use 0.0.0.0 and firewall port 9090.
# Prometheus and Grafana themselves are published on localhost only.
SOMNIUM_METRICS_BIND=172.17.0.1 ./Redis &

# Spin up Prometheus & Grafana in the background
docker-compose up -d

```

| Service | Endpoint / URL | Description |
| --- | --- | --- |
| **Metrics Endpoint** | `http://<SOMNIUM_METRICS_BIND>:9090/metrics` | Raw Prometheus exposition format (`db_*` metrics: keys, commands, cold storage, AOF sync, replication) |
| **Prometheus** | `http://localhost:9091` | Scrapes the exporter every 2 seconds |
| **Grafana** | `http://localhost:3000` | No dashboard is provisioned: add Prometheus (`http://prometheus:9090`) as a data source and build panels from the `db_*` metrics |

---

## Getting Started

### Prerequisites

Ensure your system meets the following requirements:

* **OS:** Linux Kernel 5.6+ (`io_uring` with accept and write support)
* **Compiler:** C++20 compiler with coroutine support (tested with GCC 13 and 15)
* **Build Tools:** CMake 3.20+
* **Libraries:** `liburing` and OpenSSL 3 (`sudo apt install liburing-dev libssl-dev` on Debian/Ubuntu)

### Build Instructions

The build configuration automatically applies aggressive compiler optimizations (`-O3`).

```bash
# 1. Clone the repository
git clone https://github.com/Pop-Iuliu/SomniumDB.git
cd SomniumDB

# 2. Create and enter build directory
mkdir -p build && cd build

# 3. Configure and compile
cmake -DCMAKE_BUILD_TYPE=Release ..
make -j$(nproc)

# 4. Launch the server (the CMake target is named Redis)
./Redis

```

---

## Security

To report a vulnerability, see [`SECURITY.md`](SECURITY.md). The threat model and the hardening work are tracked in [`securityprogress.md`](securityprogress.md).

Deployment checklist:

* Run the server as a dedicated non-root user.
* Start it in a working directory owned by that user with mode `0700`: the data files (`appendonly.*`, `room_*.bin`, `room_*.cold`) are written there.
* Set `SOMNIUM_PASSWORD` to a long random value (for example `openssl rand -hex 32`). Every client and replication peer that knows it is fully trusted.
* Keep `SOMNIUM_BIND` and `SOMNIUM_METRICS_BIND` on localhost unless something outside the host needs them.
* Firewall the server port (`6379` by default) and the metrics port (`9090`).
* Encrypt anything that crosses a network, with native TLS or a tunnel (see below).

### Encrypted transport

Without TLS settings SomniumDB speaks plain TCP, so the password and the data are readable on the wire. Encrypt everything that leaves the host, either natively or with a tunnel.

**Native TLS.** Set `SOMNIUM_TLS_CERT` and `SOMNIUM_TLS_KEY` on every node. The client port then accepts only TLS (1.2 or later), and replication runs over TLS too. All nodes of a cluster share one certificate and key, as they share one password: a node replicates only to peers that present that same certificate, so there is no CA to configure. Clients verify the server against the certificate (or the CA that issued it):

```bash
# once per cluster; copy both files to every node, readable only by the server's user
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 365 \
  -subj /CN=db.example.com -addext "subjectAltName=DNS:db.example.com" \
  -keyout somnium.key -out somnium.crt
SOMNIUM_TLS_CERT=somnium.crt SOMNIUM_TLS_KEY=somnium.key SOMNIUM_PASSWORD=<secret> ./Redis
redis-cli --tls --cacert somnium.crt -h db.example.com -a <secret>   # or rediss:// in client libraries
```

TLS encrypts; it does not replace the password, so `SOMNIUM_PASSWORD` is still required off localhost. Plain-text clients are disconnected. Every node and client needs the same setting: a plain-text node cannot replicate to a TLS node, and the reverse.

The tunnels below need no change to the server.

**Cost of replication.** Replication shares the one thread with the commands. At full `SET` load, one peer lowered the write rate to about 80 to 85% and two peers to about 75%; over TLS to about 63% and 52 to 66%. A node without peers pays nothing. Prefer numeric addresses in `SOMNIUM_PEERS`: looking up a host name stops all clients until the DNS server answers, for up to a second per name server. It happens at the first connection and after a failed one.

**Replication: WireGuard.** Put the nodes on a private WireGuard network and replicate over its addresses. On node 1 (`10.0.0.1`); node 2 mirrors it:

```ini
# /etc/wireguard/wg0.conf  (keys: wg genkey | tee private.key | wg pubkey > public.key)
[Interface]
Address = 10.0.0.1/24
ListenPort = 51820
PrivateKey = <node 1 private key>

[Peer]
PublicKey = <node 2 public key>
AllowedIPs = 10.0.0.2/32
Endpoint = node2.example.com:51820
```

```bash
wg-quick up wg0
SOMNIUM_BIND=10.0.0.1 SOMNIUM_PASSWORD=<shared secret> SOMNIUM_PEERS=10.0.0.2:6379 ./Redis
```

Firewall port 6379 everywhere except on `wg0`.

**Remote clients: stunnel.** The server stays on localhost; stunnel terminates TLS next to it, and a second stunnel on the client machine verifies the server's certificate:

```bash
openssl req -x509 -newkey rsa:3072 -nodes -days 365 -subj /CN=somnium \
    -keyout somnium.key -out somnium.crt   # copy somnium.crt (not the key) to the clients
```

```ini
; server host: TLS on 6380 -> SomniumDB on localhost
[somnium]
accept = 0.0.0.0:6380
connect = 127.0.0.1:6379
cert = /etc/stunnel/somnium.crt
key = /etc/stunnel/somnium.key
```

```ini
; client host: plain on localhost:6379 -> TLS to the server, certificate pinned
client = yes
[somnium]
accept = 127.0.0.1:6379
connect = db.example.com:6380
verifyPeer = yes
CAfile = /etc/stunnel/somnium.crt
```

Clients then connect to their own `127.0.0.1:6379` (`redis-cli -a <password>`). The tunnel makes the server reachable from the network, so `SOMNIUM_PASSWORD` must be set even though `SOMNIUM_BIND` is still localhost. A replication peer can use the same client-side stunnel when WireGuard is not an option: point `SOMNIUM_PEERS` at the local stunnel port.

---

## Benchmarks

Measured head-to-head against **Redis 6.0.16** on the same machine, using `redis-benchmark` (100,000 operations per test). The reference Redis ran as a dedicated instance (empty dataset, no persistence), and SomniumDB ran in Release mode with a clean data directory and the default `SOMNIUM_AOF_SYNC=everysec` durability policy.

### Results

Measured after the S5 (persistence contracts) milestone. Both servers measured back to back in the same session:

| Workload | Redis 6.0.16 | SomniumDB | Delta |
| --- | --- | --- | --- |
| GET, 50 clients | 79,365 ops/s | **141,044 ops/s** | **+78%** |
| SET, 50 clients | 77,700 ops/s | **110,375 ops/s** | **+42%** |
| GET, 1 client | 22,957 ops/s | 25,733 ops/s | +12% |
| SET, 1 client | 27,609 ops/s | 24,015 ops/s | -13% |
| GET pipelined (-P 16) | 980,392 ops/s | **1,137,273 ops/s** | **+16%** |
| SET pipelined (-P 16) | 676,216 ops/s | 689,655 ops/s | +2% (parity) |
| 100k x 100B insert (deep pipeline) | 1,089,913 ops/s | 564,972 ops/s | -48% |
| RSS for 63k keys (100B values) | +13 MB | +17 MB | +29% |
| CRDTMERGE, 1 client pipelined | n/a | 263,158 ops/s | SomniumDB only |

For history: before the queued-output milestone, pipelined throughput collapsed to ~19k ops/s (a blocked sender stalled the whole event loop); the same workload now runs over 50x faster. The S5 milestone also removed the SET handicap: the per-command AOF append became a single POSIX `write()` and the `everysec` fsync moved off the command thread. It now goes through `io_uring`, so neither commands nor room snapshots wait for it.

### Group commit

A write no longer costs one `write()` per command. Every mutation of an event-loop iteration is encoded into one buffer, the buffer reaches the AOF in a single `write()` (and a single `fdatasync` under `SOMNIUM_AOF_SYNC=always`), and only then are the replies sent, all at the end of the iteration (the order Redis uses in `beforeSleep`). No acknowledgement leaves before its mutation is written, and a client waiting for several replies is woken once.

When that `write()` fails (disk full, I/O error), the batch is kept and retried, and until it reaches the file every write command gets `-MISCONF` and changes nothing; reads keep working. The first write after space returns retries the batch, so no separate health check is needed. Only the batch that was in flight when the disk filled has already been acknowledged, and it is lost only if the process stops before the disk recovers.

A failed `fdatasync` is different: the kernel may already have dropped the pages, so a retry that succeeds proves nothing. The data is still in RAM, so the server refuses writes with `-MISCONF` until a checkpoint started after the failure has saved it in the snapshots; it tries one per second. Under `SOMNIUM_AOF_SYNC=always`, where a reply promises that the write is on disk, a failed `write()` or `fdatasync` makes the server exit without replying, as Redis does.

Measured on a different machine than the table above (Intel i5-12500H, WSL2 on kernel 6.18, Redis 8.0.5): median of 7 runs, a fresh server for every run. "Before" is `main` at `b07873a`.

| Workload | SomniumDB before | SomniumDB after | Redis, AOF `everysec` | Redis, no persistence |
| --- | --- | --- | --- | --- |
| SET, 1 client | 16,404 ops/s | 20,210 ops/s | 19,113 ops/s | 20,283 ops/s |
| SET, 50 clients | 52,383 ops/s | 131,233 ops/s | 170,357 ops/s | 157,728 ops/s |
| SET pipelined (-P 16) | 178,571 ops/s | **1,388,889 ops/s** | 1,020,408 ops/s | 1,666,666 ops/s |
| 100k x 100B insert (deep pipeline, -P 64) | 141,688 ops/s | **862,344 ops/s** | 709,446 ops/s | 1,176,847 ops/s |

GET changes little (+10% pipelined, from the single wake-up). With the same durability on both sides, pipelined SET is ahead of Redis (+36% at `-P 16`, +22% on the deep pipeline). Against a Redis with persistence switched off, SomniumDB is still 27% behind on the deep pipeline: it always writes its AOF.

### Correctness under load

Both servers passed an independent verification probe: 10,000 unique keys written and read back byte-for-byte (10,000/10,000 on both). SomniumDB's internal command counter matched the exact number of benchmark commands, and the Prometheus metrics stayed consistent with the real dataset throughout the run.

### Interpretation

* **Unpipelined GET wins by ~1.8x.** The `io_uring` poll-read-write loop has less per-request overhead than Redis's epoll path on this kernel (6.8) and hardware.
* **SET is no longer taxed.** With the AOF write reduced to one syscall per record and durability fsyncs running outside the command thread (policy `everysec`), SET outperforms Redis with 50 clients and reaches pipelined parity; with a single client it is still 13% behind. The target interval is one second; a stalled disk can stretch the unsynced window, which `/metrics` reports instead of hiding. Choose `SOMNIUM_AOF_SYNC=always` when durability must cover power loss on every acknowledged write (throughput drops accordingly); `no` for maximum speed when only crash-safety against process death is needed.
* **Deep pipelines were held back by persistence, not by parsing.** The ~2x gap in the first table was one `write()` and one wake-up of the fsync thread per command, plus one wake-up of the client per reply batch. [Group commit](#group-commit) removes all three. What remains against a Redis without persistence is the AOF write itself and the key lookup in `std::unordered_map`, about a quarter of the command thread's CPU.
* **Memory is +29% per key**, coming from per-record CRDT metadata and pool slack.

### How to reproduce

```bash
# SomniumDB in Release mode on a free port (REDIS_PORT overrides the default 6379)
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release
mkdir -p /tmp/somnium-bench && cd /tmp/somnium-bench
REDIS_PORT=6380 SOMNIUM_NO_METRICS=1 /path/to/build-release/Redis &

# Dedicated reference Redis (does not touch any system instance)
redis-server --port 6399 --save "" --appendonly no --dir /tmp/somnium-bench2 &

# Run the same matrix
redis-benchmark -h 127.0.0.1 -p 6399 -t set,get -c 50 -n 100000 --csv
redis-benchmark -h 127.0.0.1 -p 6380 -t set,get -c 50 -n 100000 --csv
redis-benchmark -h 127.0.0.1 -p 6399 -t set,get -c 1  -n 50000 --csv
redis-benchmark -h 127.0.0.1 -p 6380 -t set,get -c 1  -n 50000 --csv
redis-benchmark -h 127.0.0.1 -p 6399 -t set,get -c 50 -n 100000 -P 16 --csv
redis-benchmark -h 127.0.0.1 -p 6380 -t set,get -c 50 -n 100000 -P 16 --csv

# Deep pipeline with 100B values over a random 100k keyspace (also used for the RSS delta:
# measure VmRSS of each server before/after; -r makes the keys distinct)
redis-benchmark -h 127.0.0.1 -p 6399 -t set -c 50 -n 100000 -d 100 -r 100000 -P 64 --csv
redis-benchmark -h 127.0.0.1 -p 6380 -t set -c 50 -n 100000 -d 100 -r 100000 -P 64 --csv

# Reference Redis with SomniumDB's default durability (the group commit table)
redis-server --port 6399 --save "" --appendonly yes --appendfsync everysec --dir /tmp/somnium-bench2 &
```

Numbers vary across machines, kernels, and virtualization. The meaningful comparison is relative behavior between the two servers on identical hardware, run back to back.
