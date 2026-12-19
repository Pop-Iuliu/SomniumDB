"""Persistenta: checkpoint + WAL (persistenceprogress.md).

PER-1: replay-ul sterge tombstone-ul unei chei scrise din nou. Cu peer-i,
SET, DEL, SET, restart lasa tombstone-ul in RAM; rescrierea pune DEL-ul dupa
valoare, deci urmatorul restart pierdea cheia.

PER-2: o camera se trezeste complet sau deloc. Un snapshot ilizibil refuza
camera lui (nu o trezeste goala si scriibila), ramane neatins, si rescrierile
nu pierd camera. In timpul rescrierii nicio camera nu hiberneaza: copilul
citeste snapshot-urile de acum, dar indexul cold de la fork.

PER-3: o citire esuata din cold storage nu e o cheie absenta. GET, SET si DEL
pe cheia ilizibila raspund cu eroare si n-o schimba, deci n-o suprascriu si nu
raporteaza 0 sters.

PER-4: recovery-ul nu strica si nu citeste gresit AOF-ul. Un AOF care exista dar
nu poate fi deschis sau citit, si o rescriere de la pornire care esueaza, opresc
pornirea si lasa fisierul neatins. Cel mai mare MSET acceptat supravietuieste
restartului. Un AOF redeschis isi stie dimensiunea, deci coada copiata de
rescriere e chiar coada.

PER-5: un ROOM refuzat de peer opreste batch-ul de replicare. Scrierile unei
camere pleaca doar dupa +OK la ROOM-ul ei, deci nu cad in camera selectata
inainte, iar frontiera pleaca doar cu tot batch-ul confirmat, deci reincercarea
nu e respinsa ca prea veche.
"""

import os
import signal
import subprocess
import time

from common import Client, Server, report, resp_cmd, run_with_retry, wait_until

# peer-ul nu raspunde niciodata: watermark-ul ramane 0, tombstone-urile raman
ENV = {"SOMNIUM_NO_METRICS": "1", "SOMNIUM_NODE_ID": "1", "SOMNIUM_PEERS": "127.0.0.1:1"}


def kill_restart(srv):
    srv.proc.kill()
    srv.proc.communicate()
    srv.wait_port_free()
    srv.start()


def rewriting(c):
    return b"Rescriere AOF: in curs" in c.cmd("INFO")[1]


def wait_rewrite(c):
    deadline = time.time() + 30
    while rewriting(c) and time.time() < deadline:
        time.sleep(0.05)


def rewrite(c):
    c.cmd("REWRITEAOF")
    wait_rewrite(c)


def sec_tomb_cleared_on_replay(check):
    srv = Server(env_extra=ENV, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        for cmd in (("SET", "a", "1"), ("DEL", "a"), ("SET", "a", "2"),
                    ("SET", "b", "1"), ("DEL", "b"), ("MSET", "b", "2", "x", "0"),
                    ("SET", "gone", "1"), ("DEL", "gone"), ("SET", "gone", "2"), ("DEL", "gone")):
            c.cmd(*cmd)
        kill_restart(srv)
        rewrite(Client(srv))
        kill_restart(srv)
        c = Client(srv)
        check("PER-1: SET dupa DEL supravietuieste replay + rescriere + replay",
              c.cmd("GET", "a") == ("bulk", b"2"), c.cmd("GET", "a"))
        check("PER-1: MSET dupa DEL supravietuieste replay + rescriere + replay",
              c.cmd("GET", "b") == ("bulk", b"2"), c.cmd("GET", "b"))
        check("PER-1: o cheie a carei ultima scriere e DEL ramane stearsa",
              c.cmd("GET", "gone")[0] == "nil", c.cmd("GET", "gone"))
    finally:
        srv.cleanup()


def sec_unreadable_snapshot(check):
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        c.cmd("ROOM", "x")
        c.cmd("SET", "k", "v")
        check("PER-2: ROOM.HIBERNATE x", c.cmd("ROOM.HIBERNATE", "x") == ("ok", "OK"))
        snap = os.path.join(srv.workdir, "room_x.bin")
        with open(snap, "wb") as f:
            f.write(b"GARBAGE-GARBAGE-9")
        r = c.cmd("ROOM", "x")
        check("PER-2: snapshot ilizibil -> camera refuzata", r == ("err", "ERR room snapshot unreadable"), r)
        r = c.cmd("GET", "k")  # clientul a ramas in x
        check("PER-2: comenzile din camera ilizibila sunt refuzate", r == ("err", "ERR room snapshot unreadable"), r)
        c.cmd("ROOM", "default")
        check("PER-2: default merge in continuare",
              c.cmd("SET", "d", "1") == ("ok", "OK") and c.cmd("GET", "d") == ("bulk", b"1"))
        rewrite(c)
        rewrite(c)
        with open(snap, "rb") as f:
            check("PER-2: doua rescrieri lasa snapshot-ul neatins", f.read() == b"GARBAGE-GARBAGE-9")
        check("PER-2: camera tot refuzata dupa rescrieri", c.cmd("ROOM", "x")[0] == "err")
        kill_restart(srv)
        c = Client(srv)
        r = c.cmd("ROOM", "x")
        check("PER-2: dupa restart camera se reface din AOF",
              r == ("ok", "OK") and c.cmd("GET", "k") == ("bulk", b"v"), r)
    finally:
        srv.cleanup()


def sec_no_hibernate_during_rewrite(check):
    # 2 chei pe camera: tot setul mare sta in cold storage, deci copilul il citeste incet
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "2"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        c.cmd("ROOM", "y")
        c.cmd("MSET", "e1", "1", "e2", "2")
        c.cmd("ROOM.HIBERNATE", "y")
        c.cmd("ROOM", "default")
        cmds = [resp_cmd("MSET", *[x for i in range(b, b + 1000) for x in (f"k{i}", "v" * 100)])
                for b in range(0, 200000, 1000)]
        c.s.sendall(b"".join(cmds))
        check("PER-2: set mare incarcat", all(c.read_reply() == ("ok", "OK") for _ in cmds))

        c.cmd("REWRITEAOF")
        c.cmd("ROOM", "y")         # trezita dupa fork
        c.cmd("SET", "e3", "3")    # 3 chei > 2: una din snapshot ajunge in cold
        r = c.cmd("ROOM.HIBERNATE", "y")
        busy = rewriting(c)
        check("PER-2: rescrierea era in curs", busy)
        check("PER-2: in timpul rescrierii camera nu hiberneaza", r[0] == "err", r)
        wait_rewrite(c)
        kill_restart(srv)
        c = Client(srv)
        c.cmd("ROOM", "y")
        got = [c.cmd("GET", k) for k in ("e1", "e2", "e3")]
        check("PER-2: cheile camerei trezite in timpul rescrierii supravietuiesc",
              got == [("bulk", b"1"), ("bulk", b"2"), ("bulk", b"3")], got)
    finally:
        srv.cleanup()


def sec_cold_read_error(check):
    # 0 chei pe camera: dupa fiecare comanda toate cheile ajung in cold storage
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "0"})
    try:
        srv.start()
        c = Client(srv)
        c.cmd("MSET", "a", "1", "b", "2", "c", "3")
        os.truncate(os.path.join(srv.workdir, "cold.bin"), 0)
        err = ("err", "ERR cold storage read error")
        replies = {"GET": c.cmd("GET", "a"), "SET": c.cmd("SET", "b", "x"), "DEL": c.cmd("DEL", "c")}
        for name, r in replies.items():
            check(f"PER-3: {name} pe o cheie ilizibila -> eroare", r == err, r)
        again = [c.cmd("GET", k) for k in ("a", "b", "c")]
        check("PER-3: cheile raman ilizibile, nu absente sau suprascrise", again == [err] * 3, again)
        check("PER-3: celelalte chei merg", c.cmd("SET", "d", "4") == ("ok", "OK"))
    finally:
        srv.cleanup()


AOF_HDR = b"*2\r\n$11\r\nSOMNIUM-AOF\r\n$1\r\n3\r\n"
ROOT = os.geteuid() == 0  # root ignora permisiunile: acele cazuri nu se pot provoca


def refused(srv):
    """Porneste binarul in directorul serverului; True daca refuza pornirea din cauza AOF-ului."""
    srv.wait_port_free()  # altfel un bind esuat arata tot ca un refuz
    env = dict(os.environ, REDIS_PORT=str(srv.port), SOMNIUM_NO_METRICS="1")
    p = subprocess.Popen([srv.bin], cwd=srv.workdir, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        out = p.communicate(timeout=5)[0]
    except subprocess.TimeoutExpired:
        p.send_signal(signal.SIGKILL)
        p.communicate()
        return False
    return p.returncode != 0 and b"pornirea e refuzata" in out


def sec_unreadable_aof(check):
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"})
    aof = os.path.join(srv.workdir, "appendonly.aof")
    try:
        os.mkdir(aof)  # open() reuseste, read() esueaza cu EISDIR: o eroare de citire, nu EOF
        check("PER-4: eroare de citire -> pornire refuzata", refused(srv))
        check("PER-4: eroare de citire -> AOF-ul ramane", os.path.isdir(aof))
        os.rmdir(aof)
        if not ROOT:
            data = AOF_HDR + resp_cmd("default", "SET", "k", "v", "SOMNIUM-META", "0", "1", "1")
            with open(aof, "wb") as f:
                f.write(data)
            os.chmod(aof, 0)
            check("PER-4: AOF care nu se poate deschide -> pornire refuzata", refused(srv))
            os.chmod(aof, 0o600)
            with open(aof, "rb") as f:
                check("PER-4: AOF-ul ramane neatins", f.read() == data)
    finally:
        srv.cleanup()


def sec_startup_rewrite_fails(check):
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    aof = os.path.join(srv.workdir, "appendonly.aof")
    try:
        data = AOF_HDR + resp_cmd("default", "SET", "k", "v", "SOMNIUM-META", "0", "1", "1") + b"XXXX\r\n"
        with open(aof, "wb") as f:
            f.write(data)
        os.mkdir(aof + ".tmp")  # rescrierea nu isi poate crea fisierul temporar
        check("PER-4: rescriere esuata la pornire -> pornire refuzata", refused(srv))
        with open(aof, "rb") as f:
            check("PER-4: AOF-ul corupt ramane neatins", f.read() == data)
        check("PER-4: nicio copie .corrupt fara rescriere reusita",
              not [f for f in os.listdir(srv.workdir) if ".corrupt" in f], os.listdir(srv.workdir))
        os.rmdir(aof + ".tmp")
        srv.start()
        c = Client(srv)
        check("PER-4: cu rescrierea posibila, starea redata ramane", c.cmd("GET", "k") == ("bulk", b"v"))
        check("PER-4: fisierul corupt pastrat dupa rescriere",
              len([f for f in os.listdir(srv.workdir) if ".corrupt" in f]) == 1, os.listdir(srv.workdir))
    finally:
        srv.cleanup()


def sec_biggest_mset(check):
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        pairs = (1024 * 1024 - 1) // 2  # cele mai multe argumente acceptate din retea
        r = c.cmd("MSET", *[x for i in range(pairs) for x in (f"m{i}", "v")])
        check("PER-4: MSET cu 524287 perechi", r == ("ok", "OK"), r)
        kill_restart(srv)
        c = Client(srv)
        got = [c.cmd("GET", k) for k in ("m0", f"m{pairs - 1}")]
        check("PER-4: MSET-ul maxim supravietuieste restartului", got == [("bulk", b"v")] * 2, got)
    finally:
        srv.cleanup()


def sec_reopened_aof_size(check):
    if ROOT:
        print("SKIP PER-4: AOF read-only la pornire (root ignora permisiunile)")
        return
    # 2 chei pe camera: tot setul mare sta in cold storage, deci rescrierea dureaza
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "2"}, keep_dir_on_retry=True)
    aof = os.path.join(srv.workdir, "appendonly.aof")
    try:
        srv.start()
        c = Client(srv)
        cmds = [resp_cmd("MSET", *[x for i in range(b, b + 1000) for x in (f"k{i}", "v" * 100)])
                for b in range(0, 200000, 1000)]
        c.s.sendall(b"".join(cmds))
        check("PER-4: set mare incarcat", all(c.read_reply() == ("ok", "OK") for _ in cmds))
        srv.stop()
        os.chmod(aof, 0o400)
        srv.start()
        c = Client(srv)
        check("PER-4: AOF read-only -> scrieri refuzate", c.cmd("SET", "k2", "v2")[0] == "err")
        os.chmod(aof, 0o600)
        check("PER-4: AOF redeschis", c.cmd("SET", "k2", "v2") == ("ok", "OK"))
        c.cmd("REWRITEAOF")
        c.cmd("SET", "k3", "v3")  # ajunge in coada copiata dupa instantaneu
        check("PER-4: rescrierea era in curs", rewriting(c))
        wait_rewrite(c)
        kill_restart(srv)
        c = Client(srv)
        got = [c.cmd("GET", k) for k in ("k0", "k2", "k3")]
        check("PER-4: dupa rescriere si restart, toate cheile",
              got == [("bulk", b"v" * 100), ("bulk", b"v2"), ("bulk", b"v3")], got)
    finally:
        srv.cleanup()


def sec_room_refused(check):
    def node(node_id, port, peer_port):
        return Server(port=port, keep_dir_on_retry=True, env_extra={
            "SOMNIUM_NO_METRICS": "1", "SOMNIUM_NODE_ID": str(node_id), "SOMNIUM_PEERS": f"127.0.0.1:{peer_port}"})

    a, b = node(1, 6391, 6392), node(2, 6392, 6391)
    try:
        a.start()
        b.start()
        ca, cb, cb_default = Client(a), Client(b), Client(b)
        cb_default.cmd("GET", "x")  # default se trezeste la prima comanda
        cb.cmd("ROOM", "r1")
        cb.cmd("ROOM", "r2")  # default, r1, r2: toate cele 3 locuri ale lui B
        ca.cmd("ROOM", "r4")
        ca.cmd("SET", "k", "v")
        time.sleep(1.5)  # cateva incercari de replicare, toate refuzate
        r = cb_default.cmd("GET", "k")
        check("PER-5: scrierea nu cade in camera selectata inainte", r[0] == "nil", r)
        check("PER-5: B elibereaza un loc", cb.cmd("ROOM.HIBERNATE", "r1") == ("ok", "OK"))
        cb.cmd("ROOM", "r4")
        check("PER-5: scrierea ajunge in camera ei dupa ce se elibereaza un loc",
              wait_until(lambda: cb.cmd("GET", "k") == ("bulk", b"v"), timeout=5), cb.cmd("GET", "k"))
    finally:
        a.cleanup()
        b.cleanup()


if __name__ == "__main__":
    fails = []
    run_with_retry(sec_tomb_cleared_on_replay, fails)
    run_with_retry(sec_unreadable_snapshot, fails)
    run_with_retry(sec_no_hibernate_during_rewrite, fails)
    run_with_retry(sec_cold_read_error, fails)
    run_with_retry(sec_unreadable_aof, fails)
    run_with_retry(sec_startup_rewrite_fails, fails)
    run_with_retry(sec_biggest_mset, fails)
    run_with_retry(sec_reopened_aof_size, fails)
    run_with_retry(sec_room_refused, fails)
    report(fails, "persist")
