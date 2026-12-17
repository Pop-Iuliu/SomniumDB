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
"""

import os
import time

from common import Client, Server, report, resp_cmd, run_with_retry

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


if __name__ == "__main__":
    fails = []
    run_with_retry(sec_tomb_cleared_on_replay, fails)
    run_with_retry(sec_unreadable_snapshot, fails)
    run_with_retry(sec_no_hibernate_during_rewrite, fails)
    run_with_retry(sec_cold_read_error, fails)
    report(fails, "persist")
