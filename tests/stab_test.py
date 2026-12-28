"""Stabilitate: regresii gasite la testul de stres.

Verifica: o scriere partiala (disc plin) nu lasa o inregistrare rupta nici in AOF
(altfel replay-ul pierde tot ce urmeaza dupa ea), nici in cold storage (altfel
indexul citeste valoarea altei chei). Discul plin e simulat fara root: limita de
marime a fisierelor procesului (RLIMIT_FSIZE, prin prlimit) face ca urmatoarea
scriere mare sa ajunga partial si sa esueze cu EFBIG, iar ridicarea ei e spatiul
eliberat. Limita de fd-uri: SOMNIUM_MAXCLIENTS incape in ea (ridicata sau
micsorata la pornire), iar fara fd-uri acceptul nu intra in bucla.
"""

import os
import resource
import socket
import stat
import subprocess
import sys
import tempfile
import time

from common import cold_size, REPO, Client, Server, report, resp_cmd, run_with_retry, wait_until

ENV = {"SOMNIUM_NO_METRICS": "1", "SOMNIUM_AOF_SYNC": "no"}
UNLIMITED = resource.RLIM_INFINITY


def limit_file_size(srv, soft):
    resource.prlimit(srv.proc.pid, resource.RLIMIT_FSIZE, (soft, UNLIMITED))


def size(srv, name):
    return os.path.getsize(os.path.join(srv.workdir, name))


def sec_torn_aof(check):
    srv = Server(env_extra=ENV, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        c.cmd("SET", "before", "1")
        limit_file_size(srv, size(srv, "appendonly.1.aof") + 40000)
        c.cmd("SET", "big", b"x" * 100000)  # ajunge partial in AOF si esueaza
        check("disc plin: SAVE raporteaza eroarea", c.cmd("SAVE")[0] == "err")
        limit_file_size(srv, UNLIMITED)  # spatiul revine
        for i in range(10):
            c.cmd("SET", f"later{i}", f"v{i}")
        check("spatiu eliberat: AOF sanatos din nou", c.cmd("SAVE")[0] == "ok")
        c.close()

        srv.restart()
        c = Client(srv)
        check("restart: scrierea dinainte supravietuieste", c.cmd("GET", "before") == ("bulk", b"1"))
        kept = sum(c.cmd("GET", f"later{i}") == ("bulk", f"v{i}".encode()) for i in range(10))
        check("restart: scrierile de dupa eliberarea spatiului supravietuiesc", kept == 10, f"{kept}/10")
        c.close()
        log = open(os.path.join(srv.workdir, "server.0.log"), "rb").read()
        check("restart: fara coada trunchiata sau AOF corupt",
              b"trunchiata" not in log and b"corupt" not in log, log[-400:])
    finally:
        srv.cleanup()


def sec_refused_writes(check):
    # STAB-4 (D1): cat AOF-ul nu poate fi scris, o scriere nu primeste +OK si nu schimba RAM-ul
    srv = Server(env_extra=ENV, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        c.cmd("SET", "k", "old")
        limit_file_size(srv, size(srv, "appendonly.1.aof") + 40000)
        c.cmd("SET", "big", b"x" * 100000)  # lotul in zbor la umplerea discului: ramane de scris
        now = str(int(time.time() * 1000))
        writes = [("SET", "k", "new"), ("DEL", "k"), ("MSET", "k", "m", "n", "1"), ("EXPIRE", "k", "100"),
                  ("PEXPIRE", "k", "100"), ("PERSIST", "k"), ("CRDTMERGE", "k", "peer", now, "2"),
                  ("CRDTDEL", "k", now, "2")]
        replies = [c.cmd(*w) for w in writes]
        check("disc plin: fiecare scriere refuzata cu -MISCONF",
              all(r[0] == "err" and r[1].startswith("MISCONF") for r in replies), replies)
        check("disc plin: RAM-ul neschimbat, citirile merg",
              c.cmd("GET", "k") == ("bulk", b"old") and c.cmd("EXISTS", "n") == ("int", 0)
              and c.cmd("TTL", "k") == ("int", -1))
        def pipeline(*cmd):  # 20000 de comenzi deodata: raspunsurile si durata lor
            start = time.time()
            c.s.sendall(resp_cmd(*cmd) * 20000)
            return [c.read_reply() for _ in range(20000)], time.time() - start
        _, reads = pipeline("GET", "k")
        replies, writes = pipeline("SET", "p", "v")
        check("disc plin: un pipeline refuzat nu rescrie lotul la fiecare comanda",
              all(r[1].startswith("MISCONF") for r in replies) and writes < 3 * reads + 0.02,
              (round(reads, 3), round(writes, 3)))
        logged = open(os.path.join(srv.workdir, "server.0.log"), "rb").read().count(b"scriere esuata")
        check("disc plin: reincercarile nu umplu logul", logged == 1, logged)
        limit_file_size(srv, UNLIMITED)  # spatiul revine: prima scriere reincearca lotul ramas
        check("spatiu eliberat: scrierile sunt acceptate", c.cmd("SET", "k", "new") == ("ok", "OK"))
        c.close()

        srv.restart()
        c = Client(srv)
        check("restart: lotul ramas a ajuns in AOF", c.cmd("GET", "big") == ("bulk", b"x" * 100000))
        check("restart: scrierea de dupa eliberare supravietuieste, cele refuzate nu exista",
              c.cmd("GET", "k") == ("bulk", b"new") and c.cmd("EXISTS", "n") == ("int", 0))
        c.close()
    finally:
        srv.cleanup()


def sec_always_write_failure(check):
    # sub `always`, un +OK inseamna "pe disc": un write() esuat inchide serverul, fara raspuns
    srv = Server(env_extra={**ENV, "SOMNIUM_AOF_SYNC": "always"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        c.cmd("SET", "k", "old")
        limit_file_size(srv, size(srv, "appendonly.1.aof") + 40000)
        try:
            reply = c.cmd("SET", "big", b"x" * 100000)
        except ConnectionError:
            reply = None
        check("always: o scriere care nu a ajuns in AOF nu primeste raspuns", reply is None, reply)
        c.close()
        check("always: serverul iese cu codul 1", wait_until(lambda: srv.proc.poll() is not None, 5) and
              srv.proc.returncode == 1, srv.proc.poll())
        if srv.proc.poll() is None:
            return

        srv.wait_port_free()
        srv.start()
        c = Client(srv)
        check("always, restart: scrierea confirmata exista, cealalta nu",
              c.cmd("GET", "k") == ("bulk", b"old") and c.cmd("EXISTS", "big") == ("int", 0))
        check("always, restart: scrierile merg", c.cmd("SET", "k", "new") == ("ok", "OK"))
        c.close()
    finally:
        srv.cleanup()


# cat exista fisierul sync_fails in directorul de date, fdatasync esueaza: cel apelat direct
# si cel pus in ring (acolo descriptorul devine invalid chiar inainte de trimitere)
FAILING_SYNC = b"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <liburing.h>
#include <sys/syscall.h>
#include <unistd.h>
static int fails(void) { return access("sync_fails", F_OK) == 0; }
int fdatasync(int fd) {
    if (fails()) { errno = EIO; return -1; }
    return syscall(SYS_fdatasync, fd);
}
static void spoil(struct io_uring* ring) {
    if (!fails()) return;
    struct io_uring_sq* sq = &ring->sq;
    for (unsigned i = sq->sqe_head; i != sq->sqe_tail; i++) {
        struct io_uring_sqe* sqe = &sq->sqes[i & sq->ring_mask];
        if (sqe->opcode == IORING_OP_FSYNC) sqe->fd = -1;
    }
}
int io_uring_submit(struct io_uring* ring) {
    spoil(ring);
    return ((int (*)(struct io_uring*))dlsym(RTLD_NEXT, "io_uring_submit"))(ring);
}
int io_uring_submit_and_wait_timeout(struct io_uring* ring, struct io_uring_cqe** cqe, unsigned n,
                                     struct __kernel_timespec* ts, sigset_t* mask) {
    spoil(ring);
    return ((int (*)(struct io_uring*, struct io_uring_cqe**, unsigned, struct __kernel_timespec*, sigset_t*))
            dlsym(RTLD_NEXT, "io_uring_submit_and_wait_timeout"))(ring, cqe, n, ts, mask);
}
"""


def sec_failed_sync(check):
    # dupa un fdatasync esuat, kernelul poate sa fi aruncat paginile, iar urmatorul "reuseste"
    # degeaba: scrierile se refuza pana cand starea din RAM ajunge in snapshot-uri
    srv = Server(keep_dir_on_retry=True)
    lib = os.path.join(srv.workdir, "sync.so")
    subprocess.run(["cc", "-shared", "-fPIC", "-xc", "-", "-o", lib], input=FAILING_SYNC, check=True)
    srv.env_extra = {**ENV, "SOMNIUM_AOF_SYNC": "everysec", "SOMNIUM_AOF_SYNC_INTERVAL_MS": "50", "LD_PRELOAD": lib,
                     "ASAN_OPTIONS": os.environ.get("ASAN_OPTIONS", "") + ":verify_asan_link_order=0"}
    flag = os.path.join(srv.workdir, "sync_fails")

    def refused(i=iter(range(10**9))):
        reply = c.cmd("SET", f"probe{next(i)}", "v")
        if reply == ("ok", "OK"):
            return False
        return reply[1].startswith("MISCONF")

    try:
        srv.start()
        c = Client(srv)
        open(flag, "w").close()
        # prima scriere, deci nimic nu putea esua inaintea ei: confirmata, dar sincronizarea ei esueaza
        check("scrierea de dinaintea esecului e confirmata", c.cmd("SET", "lost", "1") == ("ok", "OK"))
        if not wait_until(refused, 5, 0.02):
            return check("fdatasync esuat: scrierile sunt refuzate cu -MISCONF", False)
        check("fdatasync esuat: citirile merg", c.cmd("GET", "lost") == ("bulk", b"1"))
        check("fdatasync esuat: INFO si SAVE o spun",
              b"ERORI SCRIERE" in c.cmd("INFO")[1] and c.cmd("SAVE")[0] == "err")
        time.sleep(2.5)  # cateva checkpoint-uri esuate
        check("fdatasync esuat: scrierile raman refuzate", refused())
        check("fdatasync esuat: jurnalul nu se sterge", os.path.exists(os.path.join(srv.workdir, "appendonly.1.aof")))

        os.unlink(flag)
        check("disc revenit: scrierile sunt acceptate", wait_until(lambda: not refused(), 15))
        # segmentul nesigur nu mai conteaza: tot ce tinea e in snapshot
        check("disc revenit: segmentul nesincronizat e inlocuit de un checkpoint",
              not os.path.exists(os.path.join(srv.workdir, "appendonly.1.aof")))
        c.cmd("SET", "after", "1")
        srv.proc.kill()
        srv.proc.communicate()
        srv.wait_port_free()
        srv.start()
        c = Client(srv)
        check("disc revenit, SIGKILL: scrierile confirmate exista",
              c.cmd("MGET", "lost", "after") == ("array", [("bulk", b"1")] * 2))
        c.close()
    finally:
        srv.cleanup()


def sec_sync_while_rotating(check):
    # segmentul se schimba cat fdatasync-ul lui e in ring: un descriptor inchis prea devreme ar
    # da EBADF, deci -MISCONF la scrierile urmatoare
    srv = Server(env_extra={**ENV, "SOMNIUM_AOF_SYNC": "everysec", "SOMNIUM_AOF_SYNC_INTERVAL_MS": "1"})
    try:
        srv.start()
        c = Client(srv)
        refused, n = [], 0
        deadline = time.time() + 3
        while time.time() < deadline and not refused:
            replies = [c.cmd("SET", f"k{n % 100}", b"x" * 20000), c.cmd("REWRITEAOF")]
            refused = [r for r in replies if r[0] == "err" and "MISCONF" in r[1]]
            n += 1
        check("REWRITEAOF in timpul fdatasync-ului: nicio scriere refuzata", not refused and n > 20, (n, refused))
        with open(srv._log.name, "rb") as log:  # un esec poate fi acoperit de checkpoint-ul urmator
            check("REWRITEAOF in timpul fdatasync-ului: niciun fdatasync esuat", b"fdatasync a esuat" not in log.read())
        c.close()
    finally:
        srv.cleanup()


def sec_aof_open_failure(check):
    # segmentul nou nu se poate crea (aici: director read-only la pornire). Fara lot ramas,
    # scrierile treceau de poarta, primeau +OK si se pierdeau; acum crearea se reincearca
    srv = Server(env_extra=ENV, keep_dir_on_retry=True)
    try:
        srv.start()  # logul exista inainte ca directorul sa devina read-only
        srv.stop()
        srv.wait_port_free()
        os.chmod(srv.workdir, 0o500)
        srv.start()
        c = Client(srv)
        reply = c.cmd("SET", "k", "lost")
        check("AOF inaccesibil: scrierea refuzata cu -MISCONF", reply[0] == "err" and reply[1].startswith("MISCONF"), reply)
        check("AOF inaccesibil: RAM-ul neschimbat", c.cmd("EXISTS", "k") == ("int", 0))
        os.chmod(srv.workdir, 0o700)
        check("AOF accesibil: scrierile sunt acceptate", c.cmd("SET", "k", "kept") == ("ok", "OK"))
        c.close()

        srv.restart()
        c = Client(srv)
        check("restart: scrierea acceptata supravietuieste", c.cmd("GET", "k") == ("bulk", b"kept"))
        c.close()
    finally:
        os.chmod(srv.workdir, 0o700)
        srv.cleanup()


def sec_torn_cold(check):
    # SOMNIUM_MAX_KEYS=0: dupa fiecare comanda toate cheile camerei pleaca in cold storage,
    # deci GET-urile cresc fisierul cold fara sa creasca AOF-ul
    srv = Server(env_extra={**ENV, "SOMNIUM_MAX_KEYS": "0"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        value = lambda i: (f"value-{i:02d}-".encode()) * 4000  # ~40 KB, alta pentru fiecare cheie
        keys = [f"k{i}" for i in range(6)]
        for i, k in enumerate(keys):
            c.cmd("SET", k, value(i))
        for _ in range(3):
            for k in keys:
                c.cmd("GET", k)
        cold = cold_size(srv.workdir)
        check("pregatire: fisierul cold mai mare decat AOF-ul", cold > size(srv, "appendonly.1.aof") + 40000)
        limit_file_size(srv, cold + 20000)  # urmatoarea evictare ajunge partial in fisierul cold
        for k in keys[:3]:
            c.cmd("GET", k)
        limit_file_size(srv, UNLIMITED)
        wrong = []
        for _ in range(2):
            for i, k in enumerate(keys):
                if c.cmd("GET", k) != ("bulk", value(i)):
                    wrong.append(k)
        check("dupa o evictare partiala, fiecare cheie isi citeste valoarea", not wrong, wrong)
        c.close()
    finally:
        srv.cleanup()


def sec_saturated_eviction(check):
    # dupa ~40k accesari count-min sketch-ul e saturat: nicio cheie nu mai pare rece, iar
    # cautarea unei victime reci (acum marginita) trebuie sa evicteze corect in continuare
    srv = Server(env_extra={**ENV, "SOMNIUM_MAX_KEYS": "500"})
    try:
        srv.start()
        c = Client(srv)
        mset = ["MSET"]
        for i in range(3000):
            mset += [f"k{i}", f"v{i}"]
        c.cmd(*mset)
        c.s.sendall(b"".join(resp_cmd("GET", f"k{i % 3000}") for i in range(45000)))
        for _ in range(45000):
            c.read_reply()
        for i in range(3000, 4000):
            c.cmd("SET", f"k{i}", f"v{i}")
        keys = [ln for ln in c.cmd("INFO")[1].decode().splitlines() if ln.startswith("Chei totale")]
        check("sketch saturat: camera tine exact SOMNIUM_MAX_KEYS in RAM", keys == ["Chei totale: 500"], keys)
        wrong = [i for i in range(4000) if c.cmd("GET", f"k{i}") != ("bulk", f"v{i}".encode())]
        check("sketch saturat: fiecare cheie (RAM sau cold) isi citeste valoarea", not wrong, wrong[:10])
        c.close()
    finally:
        srv.cleanup()


def sec_replay_budget(check):
    # STAB-1: de zece ori bugetul, apoi restart; redarea AOF-ului evicteaza ca o comanda live
    budget, max_keys, n = 200000, 100, 2000
    srv = Server(env_extra={**ENV, "SOMNIUM_MAXMEMORY": str(budget), "SOMNIUM_MAX_KEYS": str(max_keys)})
    try:
        srv.start()
        c = Client(srv)
        value = lambda i: f"{i:04d}".encode() * 250  # 1 KB, alta pentru fiecare cheie
        for i in range(n):
            c.cmd("SET", f"k{i}", value(i), *(("EX", "1000") if i % 10 == 0 else ()))
        c.cmd("PERSIST", "k200")  # in cold storage, live si la redare
        c.cmd("EXPIRE", "k201", "500")
        # sterse din cold storage; apoi sterse din RAM (GET le reincarca), dar la redare
        # GET-ul lipseste si DEL-ul le gaseste in cold storage
        deleted = list(range(300, 400)) + list(range(400, 500))
        for i in range(300, 400):
            c.cmd("DEL", f"k{i}")
        for i in range(400, 500):
            c.cmd("GET", f"k{i}")
            c.cmd("DEL", f"k{i}")
        c.close()

        srv.restart()
        c = Client(srv)
        info = dict(ln.split(": ", 1) for ln in c.cmd("INFO")[1].decode().splitlines() if ": " in ln)
        keys, resident = int(info["Chei totale"]), int(info["Octeti rezidenti"])
        check("restart: cheile din RAM in SOMNIUM_MAX_KEYS", keys <= max_keys, keys)
        check("restart: octetii rezidenti in SOMNIUM_MAXMEMORY", resident <= budget, resident)

        gone = set(deleted)
        wrong = [i for i in range(n) if c.cmd("GET", f"k{i}") != (("nil", None) if i in gone else ("bulk", value(i)))]
        check("restart: fiecare cheie isi citeste valoarea, cele sterse raman sterse", not wrong, wrong[:10])
        ttl = lambda k: c.cmd("TTL", k)[1]
        check("restart: TTL-urile supravietuiesc",
              990 <= ttl("k0") <= 1000 and ttl("k200") == -1 and 490 <= ttl("k201") <= 500 and ttl("k1") == -1,
              [ttl(k) for k in ("k0", "k200", "k201", "k1")])
        c.close()
    finally:
        srv.cleanup()


COMPACT_MIN = 64 << 20  # kAutoCompactMin, src/storage/eviction_manager.h
CHURN_KEYS = [f"c{i}" for i in range(10)]
churn_value = lambda k: f"{k}-".encode() * 33000  # ~100 KB
CHURN_LIVE = sum(len(churn_value(k)) + 20 for k in CHURN_KEYS)  # inregistrarile vii din fisierul cold


def fill(c):
    for k in CHURN_KEYS:
        c.cmd("SET", k, churn_value(k))


def churn(c, srv, gets):
    # cu SOMNIUM_MAX_KEYS=0 fiecare GET reincarca o cheie si o evicteaza la loc: o
    # inregistrare noua in fisierul cold, cea veche devine obsoleta. Intoarce cheile citite
    # gresit si cea mai mare marime a fisierul cold vazuta intre loturi.
    wrong, peak = set(), 0
    for start in range(0, gets, 50):
        batch = [CHURN_KEYS[i % len(CHURN_KEYS)] for i in range(start, min(start + 50, gets))]
        c.s.sendall(b"".join(resp_cmd("GET", k) for k in batch))
        wrong |= {k for k in batch if c.read_reply() != ("bulk", churn_value(k))}
        peak = max(peak, cold_size(srv.workdir))
    return wrong, peak


def sec_cold_autocompact(check):
    # STAB-2: fisierul cold se compacteaza singur, fara COMPACT
    srv = Server(env_extra={**ENV, "SOMNIUM_MAX_KEYS": "0"})
    try:
        srv.start()
        c = Client(srv)
        fill(c)
        wrong, peak = churn(c, srv, 2000)  # ~200 MB de evictari, de trei ori minimul
        check("churn: fiecare cheie isi citeste valoarea", not wrong, sorted(wrong))
        check("churn: fisierul cold sub 2 x datele vii + minimul", peak <= 2 * CHURN_LIVE + COMPACT_MIN, peak)
        c.close()
    finally:
        srv.cleanup()


def sec_cold_autocompact_failure(check):
    srv = Server(env_extra={**ENV, "SOMNIUM_MAX_KEYS": "0"}, keep_dir_on_retry=True)
    try:
        tmp = os.path.join(srv.workdir, "room_default.2.cold")
        os.mkdir(tmp)  # injectie, ca in tests/s1_test.py: compactarea nu poate crea fisierul
        srv.start()
        c = Client(srv)
        fill(c)
        wrong, _ = churn(c, srv, 1000)  # ~100 MB: o singura data peste minim
        log = b"".join(open(os.path.join(srv.workdir, f), "rb").read()
                       for f in os.listdir(srv.workdir) if f.startswith("server."))
        attempts = log.count(b"nu pot crea room_default.2.cold")
        check("compactare esuata: cheile isi citesc valoarea", not wrong, sorted(wrong))
        check("compactare esuata: fara reincercare la fiecare comanda", attempts == 1, attempts)
        os.rmdir(tmp)
        wrong, _ = churn(c, srv, 1000)  # fisierul mai creste cu minimul: reincercarea reuseste
        check("cauza inlaturata: compactarea reia, cheile isi citesc valoarea",
              not wrong and cold_size(srv.workdir) <= 2 * CHURN_LIVE + COMPACT_MIN, cold_size(srv.workdir))
        c.close()
    finally:
        srv.cleanup()


PROBE = """
import socket, sys, time
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
worst, end = 0.0, time.time() + float(sys.argv[2])
while time.time() < end:
    t = time.perf_counter()
    s.sendall(b"*2\\r\\n$3\\r\\nGET\\r\\n$5\\r\\nprobe\\r\\n")
    s.recv(64)  # $-1, un singur segment
    worst = max(worst, time.perf_counter() - t)
    time.sleep(0.002)
print(worst * 1000)
"""


def sec_incremental_expiry(check):
    # STAB-3: la fiecare ~5 s watchdog-ul parcurge camera dupa chei expirate; pe main tinea
    # lock-ul camerei toata parcurgerea, iar comenzile asteptau dupa el
    n = 500000
    srv = Server(env_extra=ENV)
    try:
        srv.start()
        c = Client(srv)
        for start in range(0, n, 1000):
            c.cmd("MSET", *[x for i in range(start, start + 1000) for x in (f"k{i}", "v")])
        c.s.sendall(b"".join(resp_cmd("SET", f"t{i}", "v", "PX", "100") for i in range(20000)))
        for _ in range(20000):
            c.read_reply()
        # sonda in alt proces: thread-urile Python dintr-un proces impart GIL-ul si ascund blocajele
        probe = subprocess.run([sys.executable, "-c", PROBE, str(srv.port), "6"],  # > o perioada a watchdog-ului
                               capture_output=True, text=True, timeout=60)
        worst = float(probe.stdout or "inf")
        check("expirare: niciun GET blocat peste 50 ms de parcurgerea camerei", worst < 50, f"{worst:.1f} ms")
        keys = lambda: [ln for ln in c.cmd("INFO")[1].decode().splitlines() if ln.startswith("Chei totale")]
        check("expirare: cheile cu PX scurt pleaca din RAM fara sa fie citite",
              wait_until(lambda: keys() == [f"Chei totale: {n}"], timeout=12), keys())
        c.close()
    finally:
        srv.cleanup()


def sec_replication_misaligned_offset(check):
    # offsetul salvat cade in mijlocul unei inregistrari: fisier de stare sau jurnal schimbat din afara
    peer = lambda node, port, other: Server(port=port, keep_dir_on_retry=True, env_extra={
        **ENV, "SOMNIUM_NODE_ID": str(node), "SOMNIUM_PEERS": f"127.0.0.1:{other}"})
    a, b = peer(1, 6391, 6392), peer(2, 6392, 6391)
    try:
        a.start()
        b.start()
        ca, cb = Client(a), Client(b)
        ca.cmd("SET", "k1", "v1")
        check("pregatire: k1 se replica", wait_until(lambda: cb.cmd("GET", "k1") == ("bulk", b"v1")))
        ca.close()
        a.stop()
        with open(os.path.join(a.workdir, "replication_127.0.0.1_6392.offset"), "w") as f:
            f.write("appendonly.1.aof 7\n")  # in mijlocul headerului
        a.wait_port_free()
        a.start()
        ca = Client(a)
        ca.cmd("SET", "k2", "v2")
        check("offset nealiniat: replicarea isi revine",
              wait_until(lambda: cb.cmd("GET", "k2") == ("bulk", b"v2"), timeout=10))
        ca.close()
        cb.close()
    finally:
        a.cleanup()
        b.cleanup()


def with_ulimit(flags):
    """Server pornit printr-un wrapper care ii seteaza limita de fd-uri inainte de exec."""
    real = os.path.abspath(os.environ.get("SOMNIUM_BIN") or os.path.join(REPO, "build-release", "Redis"))
    fd, wrapper = tempfile.mkstemp(prefix="somnium-ulimit-", suffix=".sh")
    with os.fdopen(fd, "w") as f:
        f.write(f'#!/bin/sh\nulimit {flags}\nexec "{real}"\n')
    os.chmod(wrapper, stat.S_IRWXU)
    return Server(bin_path=wrapper, env_extra=ENV), wrapper


def connect_many(srv, n):
    socks = []
    for _ in range(n):
        s = socket.create_connection(("127.0.0.1", srv.port), timeout=5)
        socks.append(s)
    return socks


def answers(s):
    """Eroarea de cap atins (sosita deja, fara intrebare), PONG, sau None."""
    try:
        s.settimeout(0)  # cu timeout, Python asteapta intai tot timeout-ul, chiar si cu MSG_DONTWAIT
        try:
            early = s.recv(100)
            if early:
                return early
        except BlockingIOError:
            pass
        s.settimeout(2)
        s.sendall(b"PING\r\n")
        return s.recv(100)
    except OSError:
        return None


def sec_fd_limit(check):
    # doar limita moale e mica: serverul o ridica pentru cei 10000 de clienti impliciti
    srv, wrapper = with_ulimit("-S -n 64")
    try:
        srv.start()
        socks = connect_many(srv, 100)
        ok = sum(answers(s) == b"+PONG\r\n" for s in socks)
        check("limita moale ridicata: 100 de clienti peste ulimit -n 64", ok == 100, f"{ok}/100")
        for s in socks:
            s.close()
    finally:
        srv.cleanup()
        os.unlink(wrapper)

    # si limita tare: SOMNIUM_MAXCLIENTS se micsoreaza, clientii in plus primesc eroarea
    srv, wrapper = with_ulimit("-n 64")
    try:
        srv.start()
        log = open(os.path.join(srv.workdir, "server.0.log"), "rb").read()
        check("limita tare: SOMNIUM_MAXCLIENTS micsorat si raportat", b"folosesc 32" in log, log[-300:])
        socks = connect_many(srv, 50)
        time.sleep(1)  # refuzurile pleaca la accept
        replies = [answers(s) for s in socks]
        pong = sum(r == b"+PONG\r\n" for r in replies)
        full = sum(r is not None and b"max number of clients" in r for r in replies)
        check("limita tare: 32 de clienti serviti, restul refuzati cu eroare", (pong, full) == (32, 18),
              (pong, full))
        for s in socks:
            s.close()
    finally:
        srv.cleanup()
        os.unlink(wrapper)


def sec_accept_backoff(check):
    srv = Server(env_extra=ENV)
    try:
        srv.start()
        c = Client(srv)
        # doar limita moale: cea tare nu mai poate fi ridicata fara root
        soft, hard = resource.prlimit(srv.proc.pid, resource.RLIMIT_NOFILE)
        resource.prlimit(srv.proc.pid, resource.RLIMIT_NOFILE, (40, hard))  # fd-urile se termina acum
        socks = connect_many(srv, 60)  # cele peste limita raman in backlog (accept: EMFILE)
        time.sleep(2)
        check("fara fd-uri: clientii existenti sunt serviti", c.cmd("PING") == ("ok", "PONG"))
        log = open(os.path.join(srv.workdir, "server.0.log"), "rb").read()
        lines = log.count(b"accept")
        check("fara fd-uri: acceptul nu intra in bucla (log agregat)", lines <= 5, f"{lines} linii")
        for s in socks:
            s.close()
        resource.prlimit(srv.proc.pid, resource.RLIMIT_NOFILE, (soft, hard))
        time.sleep(1.5)  # cel putin un sweep re-armeaza acceptul
        s = srv.connect()
        check("fd-uri eliberate: conexiunile noi sunt acceptate", answers(s) == b"+PONG\r\n")
        s.close()
        c.close()
    finally:
        srv.cleanup()


# primul accept pus in ring dispare fara urma
LOST_ACCEPT = b"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <liburing.h>
int io_uring_submit(struct io_uring* ring) {
    static int lost;
    struct io_uring_sq* sq = &ring->sq;
    for (unsigned i = sq->sqe_head; !lost && i != sq->sqe_tail; i++) {
        struct io_uring_sqe* sqe = &sq->sqes[i & sq->ring_mask];
        if (sqe->opcode != IORING_OP_ACCEPT) continue;
        io_uring_prep_nop(sqe);
        io_uring_sqe_set_data(sqe, 0);
        lost = 1;
    }
    return ((int (*)(struct io_uring*))dlsym(RTLD_NEXT, "io_uring_submit"))(ring);
}
"""


def sec_lost_accept(check):
    srv = Server()
    lib = os.path.join(srv.workdir, "accept.so")
    subprocess.run(["cc", "-shared", "-fPIC", "-xc", "-", "-o", lib], input=LOST_ACCEPT, check=True)
    srv.env_extra = {**ENV, "SOMNIUM_AOF_SYNC": "everysec", "SOMNIUM_AOF_SYNC_INTERVAL_MS": "50", "LD_PRELOAD": lib,
                     "ASAN_OPTIONS": os.environ.get("ASAN_OPTIONS", "") + ":verify_asan_link_order=0"}
    try:
        try:
            srv.start()  # asteapta un PONG
            ok = Client(srv).cmd("PING") == ("ok", "PONG")
        except Exception as e:
            ok = False
            print(" ", repr(e))
        check("primul accept pierdut: serverul accepta totusi conexiuni", ok)
    finally:
        srv.cleanup()


def main():
    fails = []
    for sec in (sec_torn_aof, sec_refused_writes, sec_always_write_failure, sec_failed_sync, sec_sync_while_rotating,
                sec_aof_open_failure, sec_torn_cold, sec_saturated_eviction, sec_replay_budget, sec_cold_autocompact,
                sec_cold_autocompact_failure, sec_incremental_expiry, sec_replication_misaligned_offset,
                sec_fd_limit, sec_accept_backoff, sec_lost_accept):
        run_with_retry(sec, fails)
    report(fails, "stab")


if __name__ == "__main__":
    main()
