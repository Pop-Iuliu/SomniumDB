"""Persistenta: checkpoint + WAL (persistenceprogress.md).

PER-1: replay-ul sterge tombstone-ul unei chei scrise din nou. Cu peer-i,
SET, DEL, SET, restart lasa tombstone-ul in RAM; rescrierea pune DEL-ul dupa
valoare, deci urmatorul restart pierdea cheia.

PER-2: o camera se trezeste complet sau deloc. Un snapshot ilizibil refuza
camera lui (nu o trezeste goala si scriibila), ramane neatins, si rescrierile
nu pierd camera.

PER-3: o citire esuata din cold storage nu e o cheie absenta. GET, SET si DEL
pe cheia ilizibila raspund cu eroare si n-o schimba, deci n-o suprascriu si nu
raporteaza 0 sters.

PER-4: recovery-ul nu strica si nu citeste gresit AOF-ul. Un AOF care exista dar
nu poate fi deschis sau citit, si o rescriere de la pornire care esueaza, opresc
pornirea si lasa fisierul neatins. Cel mai mare MSET acceptat supravietuieste
restartului. Un segment care nu se poate crea la pornire se creeaza la prima
scriere de dupa, iar rescrierea pastreaza tot.

PER-5: un ROOM refuzat de peer opreste batch-ul de replicare. Scrierile unei
camere pleaca doar dupa +OK la ROOM-ul ei, deci nu cad in camera selectata
inainte, iar frontiera pleaca doar cu tot batch-ul confirmat, deci reincercarea
nu e respinsa ca prea veche.

PER-6: AOF-ul e un sir de segmente. appendonly.aof din versiunile vechi e segmentul 0.
O coada rupta e acceptata doar in ultimul segment, un segment lipsa din sir refuza pornirea,
iar versiunile noi raman peste ceasul din header. Un peer la zi nu primeste nimic
din nou dupa o rescriere.

PER-7: cold storage-ul e al camerei, cu un fisier pe generatie. Compactarea scrie
generatia urmatoare si o sterge pe cea veche, descriptorul e deschis doar cat camera e
activa (redarea tine unul singur).

PER-8: snapshot-ul e un checkpoint. O camera adormita ramane adormita la restart, cu
cheile cold, termenele, versiunile si stergerile ei; orice octet schimbat din snapshot e
detectat; un crash in timpul hibernarii sau al compactarii nu pierde si nu invie nimic.

PER-9: segmentele inlocuite raman pana le primeste peer-ul, in limita
SOMNIUM_REPL_BACKLOG_BYTES. Un peer oprit mai putin primeste doar diferenta, cu tot cu
stergeri; unul gol sau ramas in urma primeste tot, din snapshot-uri si din jurnal.

PER-10: checkpoint-urile inlocuiesc rescrierea AOF. Jurnalul si redarea lui raman marginite
oricat cresc datele; un crash in orice punct al unui checkpoint nu pierde si nu invie nimic;
bazele scrise de PER-6..9 se citesc in continuare.

PER-11: o camera se copiaza in felii, intre comenzi. Ce se schimba pe parcurs nu se pierde si nu
revine, iar snapshot-ul nu tine in RAM mai mult decat bugetul.

Bugurile gasite de review: formatele vechi cu litere mici, un SOMNIUM_MAX_CLOCK_OFFSET_MS urias,
un MSET cu o cheie repetata si o inregistrare mai mare decat un batch de replicare.
"""

import os
import random
import shutil
import signal
import socket
import struct
import subprocess
import threading
import time

from common import AOF_V4, aof_paths, Client, Server, report, resp_cmd, run_with_retry, wait_until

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
        check("PER-8: si dupa restart e refuzata doar camera ilizibila",
              c.cmd("ROOM", "x") == ("err", "ERR room snapshot unreadable") and c.cmd("GET", "d") == ("bulk", b"1"))
        with open(snap, "rb") as f:
            check("PER-8: ...iar fisierul ramane neatins", f.read() == b"GARBAGE-GARBAGE-9")
        os.unlink(snap)
        kill_restart(srv)
        c = Client(srv)
        r = c.cmd("ROOM", "x")
        check("PER-2: fara fisierul stricat, camera se reface din AOF",
              r == ("ok", "OK") and c.cmd("GET", "k") == ("bulk", b"v"), r)
    finally:
        srv.cleanup()


def sec_no_hibernate_while_imaging(check):
    # cat se scrie imaginea camerei, un snapshot mai nou ar fi inlocuit de unul mai vechi
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "2", "SOMNIUM_SNAPSHOT_DELAY_MS": "700"},
                 keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        c.cmd("ROOM", "y")
        c.cmd("MSET", "e1", "1", "e2", "2", "e3", "3")
        c.cmd("REWRITEAOF")
        c.cmd("SET", "e4", "4")
        r = c.cmd("ROOM.HIBERNATE", "y")
        check("PER-10: checkpoint-ul era in curs", rewriting(c))
        check("PER-10: camera a carei imagine se scrie nu hiberneaza", r[0] == "err", r)
        r = c.cmd("COMPACT")
        check("PER-10: ...si nu se compacteaza", r[0] == "err" and rewriting(c), r)
        wait_rewrite(c)
        check("PER-10: dupa checkpoint se poate compacta", c.cmd("COMPACT")[0] == "int")
        for when in ("compactata dupa checkpoint", "dupa restart si hibernare"):
            kill_restart(srv)
            c = Client(srv)
            c.cmd("ROOM", "y")
            got = c.cmd("MGET", "e1", "e2", "e3", "e4")[1]
            check(f"PER-10: camera {when}, dupa SIGKILL", got == [("bulk", str(i).encode()) for i in range(1, 5)], got)
            check("PER-10: ROOM.HIBERNATE y", c.cmd("ROOM.HIBERNATE", "y") == ("ok", "OK"))
    finally:
        srv.cleanup()


def sec_cold_read_error(check):
    # 0 chei pe camera: dupa fiecare comanda toate cheile ajung in cold storage
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "0"})
    try:
        srv.start()
        c = Client(srv)
        c.cmd("MSET", "a", "1", "b", "2", "c", "3")
        os.truncate(os.path.join(srv.workdir, "room_default.1.cold"), 0)
        err = ("err", "ERR cold storage read error")
        replies = {"GET": c.cmd("GET", "a"), "SET": c.cmd("SET", "b", "x"), "DEL": c.cmd("DEL", "c")}
        for name, r in replies.items():
            check(f"PER-3: {name} pe o cheie ilizibila -> eroare", r == err, r)
        again = [c.cmd("GET", k) for k in ("a", "b", "c")]
        check("PER-3: cheile raman ilizibile, nu absente sau suprascrise", again == [err] * 3, again)
        check("PER-3: celelalte chei merg", c.cmd("SET", "d", "4") == ("ok", "OK"))
    finally:
        srv.cleanup()


AOF_V3 = b"*2\r\n$11\r\nSOMNIUM-AOF\r\n$1\r\n3\r\n"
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
            data = AOF_V3 + resp_cmd("default", "SET", "k", "v", "SOMNIUM-META", "0", "1", "1")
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
    tmp = os.path.join(srv.workdir, "room_default.bin.tmp")
    try:
        data = AOF_V3 + resp_cmd("default", "SET", "k", "v", "SOMNIUM-META", "0", "1", "1") + b"XXXX\r\n"
        with open(aof, "wb") as f:
            f.write(data)
        os.mkdir(tmp)  # snapshot-ul nu isi poate crea fisierul temporar
        check("PER-4: checkpoint esuat la pornire -> pornire refuzata", refused(srv))
        with open(aof, "rb") as f:
            check("PER-4: AOF-ul corupt ramane neatins", f.read() == data)
        check("PER-4: nicio copie .corrupt fara checkpoint reusit",
              not [f for f in os.listdir(srv.workdir) if ".corrupt" in f], os.listdir(srv.workdir))
        os.rmdir(tmp)
        srv.start()
        c = Client(srv)
        check("PER-4: cu checkpoint-ul posibil, starea redata ramane", c.cmd("GET", "k") == ("bulk", b"v"))
        check("PER-4: fisierul corupt pastrat dupa checkpoint",
              len([f for f in os.listdir(srv.workdir) if f.startswith("appendonly.aof.corrupt")]) == 1,
              os.listdir(srv.workdir))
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
        print("SKIP PER-4: director read-only la pornire (root ignora permisiunile)")
        return
    # 2 chei pe camera: tot setul mare sta in cold storage, iar checkpoint-ul nu le mai scrie
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "2"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        cmds = [resp_cmd("MSET", *[x for i in range(b, b + 1000) for x in (f"k{i}", "v" * 100)])
                for b in range(0, 200000, 1000)]
        c.s.sendall(b"".join(cmds))
        check("PER-4: set mare incarcat", all(c.read_reply() == ("ok", "OK") for _ in cmds))
        srv.stop()
        os.chmod(srv.workdir, 0o500)
        srv.start()
        c = Client(srv)
        check("PER-4: segmentul nou nu se poate crea -> scrieri refuzate", c.cmd("SET", "k2", "v2")[0] == "err")
        os.chmod(srv.workdir, 0o700)
        check("PER-4: segmentul se creeaza la prima scriere dupa", c.cmd("SET", "k2", "v2") == ("ok", "OK"))
        c.cmd("REWRITEAOF")
        c.cmd("SET", "k3", "v3")
        wait_rewrite(c)
        kill_restart(srv)
        c = Client(srv)
        got = [c.cmd("GET", k) for k in ("k0", "k2", "k3")]
        check("PER-4: dupa rescriere si restart, toate cheile",
              got == [("bulk", b"v" * 100), ("bulk", b"v2"), ("bulk", b"v3")], got)
    finally:
        os.chmod(srv.workdir, 0o700)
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


def names(srv):
    return [os.path.basename(p) for p in aof_paths(srv.workdir)]


def v4(clock, *records):
    return AOF_V4 + b"$%d\r\n%d\r\n" % (len(str(clock)), clock) + b"".join(
        resp_cmd("default", *r, "SOMNIUM-META", "0", "1", "1") for r in records)


def plant(srv, **files):
    """seg1=..., base1=... -> appendonly.1.aof, appendonly.1.base.aof"""
    for name, data in files.items():
        n = name.lstrip("segba")
        with open(os.path.join(srv.workdir, f"appendonly.{n}{'.base' if name[0] == 'b' else ''}.aof"), "wb") as f:
            f.write(data)


def sec_upgrade(check):
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    try:
        with open(os.path.join(srv.workdir, "appendonly.aof"), "wb") as f:
            f.write(AOF_V3 + resp_cmd("default", "SET", "old", "1", "SOMNIUM-META", "0", "1", "1"))
        srv.start()
        c = Client(srv)
        check("PER-6: cheile din appendonly.aof se citesc", c.cmd("GET", "old") == ("bulk", b"1"))
        c.cmd("SET", "new", "2")
        check("PER-6: scrierile noi merg in segmentul 1", names(srv) == ["appendonly.aof", "appendonly.1.aof"], names(srv))
        kill_restart(srv)
        c = Client(srv)
        both = ("array", [("bulk", b"1"), ("bulk", b"2")])
        check("PER-6: segmentul 0 si cel nou, dupa SIGKILL", c.cmd("MGET", "old", "new") == both)
        rewrite(c)
        check("PER-10: checkpoint-ul sterge tot ce e inaintea lui", names(srv) == ["appendonly.3.aof"], names(srv))
        kill_restart(srv)
        check("PER-10: starea din snapshot, dupa SIGKILL", Client(srv).cmd("MGET", "old", "new") == both)
    finally:
        srv.cleanup()


def reset(srv, saved, files):
    """Opreste serverul si lasa in director exact fisierele de date `files`, luate din `saved`."""
    srv.proc.kill()
    srv.proc.communicate()
    for f in os.listdir(srv.workdir):
        if f.startswith(("appendonly.", "room_")):
            os.unlink(os.path.join(srv.workdir, f))
    for f in files:
        shutil.copy(os.path.join(saved, f), srv.workdir)
    srv.wait_port_free()
    srv.start()


def sec_checkpoint_crash_points(check):
    # starile de pe disc dupa un SIGKILL in fiecare punct al unui checkpoint, refacute din fisierele reale
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "1"}, keep_dir_on_retry=True)
    saved = os.path.join(srv.workdir, "saved")
    keys = ("kept", "cold", "gone", "after")
    want = ("array", [("bulk", b"1"), ("bulk", b"1"), ("nil", None), ("bulk", b"1")])

    def save():
        for f in os.listdir(srv.workdir):
            if f.startswith(("appendonly.", "room_")):
                shutil.copy(os.path.join(srv.workdir, f), saved)

    try:
        srv.start()
        c = Client(srv)
        for room in ("default", "r"):
            c.cmd("ROOM", room)
            c.cmd("MSET", "kept", "1", "cold", "1", "gone", "1")
        kill_restart(srv)  # SET si DEL in segmente diferite: segmentul 1 singur ar invia cheia
        c = Client(srv)
        for room in ("default", "r"):
            c.cmd("ROOM", room)
            c.cmd("DEL", "gone")
        os.mkdir(saved)
        save()
        rewrite(c)
        for room in ("default", "r"):
            c.cmd("ROOM", room)
            c.cmd("SET", "after", "1")
        srv.proc.kill()
        srv.proc.communicate()
        check("PER-10: ramane doar segmentul nou", names(srv) == ["appendonly.3.aof"], names(srv))
        save()
        seg1, seg2, seg3 = [os.path.basename(p) for p in aof_paths(saved)]
        cold = [f for f in os.listdir(saved) if f.endswith(".cold")]
        d, r = "room_default.bin", "room_r.bin"
        with open(os.path.join(saved, d + ".tmp"), "wb") as f:
            f.write(b"RSNP-rupt")
        for what, files in (("dupa rotatie", (seg1, seg2, seg3)),
                            ("in timpul scrierii", (seg1, seg2, seg3, d + ".tmp")),
                            ("dupa primul snapshot", (seg1, seg2, seg3, d)),
                            ("dupa toate snapshot-urile", (seg1, seg2, seg3, d, r)),
                            ("dupa prima stergere", (seg2, seg3, d, r)),
                            ("dupa toate stergerile", (seg3, d, r))):
            reset(srv, saved, (*files, *cold))
            c = Client(srv)
            for room in ("default", "r"):
                c.cmd("ROOM", room)
                got = c.cmd("MGET", *keys)
                check(f"PER-10: crash {what}, camera {room}: nimic pierdut, nimic inviat", got == want, got)
            if r in files:
                check(f"PER-10: crash {what}: pornirea termina stergerile",
                      names(srv) == [seg3, "appendonly.4.aof"], names(srv))
    finally:
        srv.cleanup()


def sec_old_base(check):
    # un director lasat de PER-6..9, cu baza, in fiecare punct al vechii rescrieri
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    files = {"seg1": v4(1, ("MSET", "kept", "1", "gone", "1")), "seg2": v4(1, ("DEL", "gone")),
             "base2": v4(1, ("SET", "kept", "1")), "seg3": v4(1, ("SET", "after", "1"))}
    want = ("array", [("bulk", b"1"), ("nil", None), ("bulk", b"1")])
    try:
        for present in (("seg1", "seg2", "seg3"), ("seg1", "seg2", "base2", "seg3"), ("seg2", "base2", "seg3"),
                        ("base2", "seg3")):
            for f in os.listdir(srv.workdir):
                if f.startswith(("appendonly.", "room_")):
                    os.unlink(os.path.join(srv.workdir, f))
            plant(srv, **{n: files[n] for n in present})
            srv.wait_port_free()
            srv.start()
            c = Client(srv)
            got = c.cmd("MGET", "kept", "gone", "after")
            check(f"PER-10: director vechi {present}: starea", got == want, got)
            if "base2" in present:
                check(f"PER-10: director vechi {present}: ce inlocuia baza se sterge",
                      names(srv)[0] == "appendonly.2.base.aof", names(srv))
            rewrite(c)
            check(f"PER-10: director vechi {present}: checkpoint-ul sterge si baza", len(names(srv)) == 1, names(srv))
            kill_restart(srv)
            got = Client(srv).cmd("MGET", "kept", "gone", "after")
            check(f"PER-10: director vechi {present}: starea dupa checkpoint", got == want, got)
            srv.proc.kill()
            srv.proc.communicate()
    finally:
        srv.cleanup()


def sec_kill_while_imaging(check):
    # SIGKILL cu imaginea serializata, dar nescrisa: scrierile dinainte si de dupa ea raman in jurnal
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_SNAPSHOT_DELAY_MS": "3000"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        c.cmd("MSET", "a", "1", "b", "1")
        c.cmd("REWRITEAOF")
        c.cmd("SET", "a", "2")
        c.cmd("DEL", "b")
        check("PER-10: imaginea se scrie", rewriting(c))
        check("PER-10: nimic sters inainte de snapshot", len(names(srv)) == 2, names(srv))
        kill_restart(srv)
        got = Client(srv).cmd("MGET", "a", "b")
        check("PER-10: SIGKILL inainte de scriere", got == ("array", [("bulk", b"2"), ("nil", None)]), got)
    finally:
        srv.cleanup()


def pipeline(c, cmds):
    c.s.sendall(b"".join(resp_cmd(*cmd) for cmd in cmds))
    return [c.read_reply() for _ in cmds]


def sec_sliced_checkpoint(check):
    # camera se copiaza in felii: intre ele cheile se scriu, se sterg, expira si se muta intre RAM
    # si cold storage, iar tabelele cresc (rehash). Dupa SIGKILL starea e exact cea confirmata
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "10000"}, keep_dir_on_retry=True)
    rnd = random.Random(11)
    try:
        srv.start()
        c = Client(srv)
        want = {f"k{i}": f"v{i}" for i in range(30000)}
        pipeline(c, [("SET", k, v) for k, v in want.items()])
        for turn in range(4):
            cmds = [("REWRITEAOF",)]
            for i in range(12000):
                key = f"k{rnd.randrange(len(want))}"
                op = rnd.random()
                if op < 0.6:
                    cmds.append(("GET", key))  # din cold storage in RAM; alta cheie iese
                elif op < 0.7:
                    key = f"k{len(want)}"
                    want[key] = f"nou{i}"
                    cmds.append(("SET", key, want[key]))
                elif op < 0.8:
                    want[key] = f"{turn}-{i}"
                    cmds.append(("SET", key, want[key]))
                elif op < 0.9:
                    want[key] = None
                    cmds.append(("DEL", key))
                elif op < 0.95:
                    want[key] = None
                    cmds.append(("SET", key, "expira", "PX", "1"))
                elif want[key]:  # una cu PX 1 poate fi inca vie
                    cmds.append(("PEXPIRE", key, "600000"))
            started = pipeline(c, cmds)[0]
            check(f"PER-11: runda {turn}: checkpoint pornit", started[0] == "ok", started)
            wait_rewrite(c)
            check(f"PER-11: runda {turn}: segmentele vechi sterse", len(names(srv)) == 1, names(srv))
            kill_restart(srv)
            c = Client(srv)
            wrong = []
            keys = list(want)
            for at in range(0, len(keys), 1000):
                part = keys[at:at + 1000]
                for key, got in zip(part, c.cmd("MGET", *part)[1]):
                    if got != (("bulk", want[key].encode()) if want[key] else ("nil", None)):
                        wrong.append((key, want[key], got))
            check(f"PER-11: runda {turn}: starea confirmata, dupa SIGKILL", not wrong, (len(wrong), wrong[:5]))
    finally:
        srv.cleanup()


def sec_rehash_while_copying(check):
    # 85200 de chei stau in 85229 de bucket-uri (libstdc++), deci primele scrieri de dupa
    # REWRITEAOF cresc tabela in timpul copierii: cheile vechi trec in bucket-uri deja parcurse
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        pipeline(c, [("SET", f"k{i}", "v") for i in range(85200)])
        c.cmd("REWRITEAOF")
        pipeline(c, [("SET", f"k{i}", "v") for i in range(85200, 85300)])
        wait_rewrite(c)
        kill_restart(srv)
        got = Client(srv).cmd("MGET", *[f"k{i}" for i in range(85300)])[1]
        lost = [i for i, v in enumerate(got) if v != ("bulk", b"v")]
        check("PER-11: tabela creste in timpul copierii: nimic pierdut", not lost, (len(lost), lost[:5]))
    finally:
        srv.cleanup()


def sec_copy_keeps_up(check):
    # un pipeline adanc ruleaza 8192 de comenzi pe iteratie: cu o singura felie de fiecare data,
    # copierea a 100000 de chei ar dura 800000 de comenzi, iar jurnalul ar creste odata cu ele
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        pipeline(c, [("SET", f"k{i}", "v") for i in range(100000)])
        got = pipeline(c, [("REWRITEAOF",)] + [("SET", f"k{i % 100000}", "w") for i in range(300000)] + [("INFO",)])
        check("PER-11: checkpoint-ul se termina sub scrieri continue", b"Rescriere AOF: inactiva" in got[-1][1], got[-1])
    finally:
        srv.cleanup()


def sec_image_within_budget(check):
    # citirile muta chei prin RAM in timpul copierii, fara nicio urma in jurnal: snapshot-ul nu are
    # voie sa le puna pe toate in RAM, altfel camera n-ar mai incapea in buget la trezire
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAXMEMORY": "3000000"}, keep_dir_on_retry=True)
    rnd = random.Random(12)
    try:
        srv.start()
        c = Client(srv)
        pipeline(c, [("SET", f"k{i}", "v" * 100) for i in range(100000)])
        for turn in range(5):
            pipeline(c, [("SET", "k0", "v" * 100), ("REWRITEAOF",)])
            # loturi mici: un pipeline adanc s-ar termina inainte sa inceapa parcurgerea indexului cold
            while rewriting(c):
                pipeline(c, [("GET", f"k{rnd.randrange(100000)}") for _ in range(100)])
            kill_restart(srv)
            c = Client(srv)
            got = c.cmd("GET", "k7")
            check(f"PER-11: runda {turn}: camera incape in buget dupa SIGKILL", got == ("bulk", b"v" * 100), got)
    finally:
        srv.cleanup()


def replayed(srv):
    line = [x for x in server_log(srv).split(b"\n") if b"AOF Recovery" in x][-1]
    return int(line.split(b":")[1].split()[0])


def log_size(srv):
    total = 0
    for path in aof_paths(srv.workdir):
        try:
            total += os.path.getsize(path)
        except FileNotFoundError:
            pass  # sters de checkpoint dupa listare
    return total


def sec_bounded_log(check):
    limit = 1000000  # peste snapshot (indexul cold a 30000 de chei): altfel el da limita jurnalului
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "50",
                            "SOMNIUM_AOF_REWRITE_MIN_BYTES": str(limit)}, keep_dir_on_retry=True)
    try:
        srv.start()
        records, total = [], 0
        for keys in (3000, 30000):
            c = Client(srv)
            biggest = 0
            for start in range(total, keys, 100):
                cmds = [resp_cmd("SET", f"k{i}", "v" * 100) for i in range(start, start + 100)]
                c.s.sendall(b"".join(cmds))
                for _ in cmds:
                    c.read_reply()
                wait_rewrite(c)  # altfel jurnalul creste cat timp dureaza fsync-ul, oricat de lent e discul
                biggest = max(biggest, log_size(srv))
            total = keys
            check(f"PER-10: scrieri continue in default, {keys} chei: jurnalul ramane marginit",
                  biggest < 2 * limit, biggest)
            kill_restart(srv)
            records.append(replayed(srv))
            c = Client(srv)
            got = c.cmd("MGET", *[f"k{i}" for i in range(0, keys, keys // 100)])[1]
            check(f"PER-10: {keys} chei dupa SIGKILL", got == [("bulk", b"v" * 100)] * 100)
        check("PER-10: de 10 ori mai multe date, aceeasi limita la redare", max(records) < 2 * limit // 200, records)
    finally:
        srv.cleanup()


def sec_segment_rules(check):
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    try:
        for what, files in (("in mijloc", {"seg1": v4(1), "seg3": v4(1)}),
                            ("dupa baza", {"base1": v4(1), "seg3": v4(1)}),
                            ("dupa baza, ultimul", {"base1": v4(1)})):
            plant(srv, **files)
            before = names(srv)
            check(f"PER-6: segment lipsa {what} -> pornire refuzata", refused(srv))
            check(f"PER-6: segment lipsa {what} -> fisierele raman", names(srv) == before, names(srv))
            for path in aof_paths(srv.workdir):
                os.unlink(path)

        torn = resp_cmd("default", "SET", "torn", "1", "SOMNIUM-META", "0", "1", "1")[:-5]
        plant(srv, seg1=v4(1, ("SET", "a", "1")), seg2=v4(1, ("SET", "b", "1")) + torn)
        srv.start()
        got = Client(srv).cmd("MGET", "a", "b", "torn")
        check("PER-6: coada rupta in ultimul segment se taie",
              got == ("array", [("bulk", b"1"), ("bulk", b"1"), ("nil", None)]), got)
        check("PER-6: coada rupta in ultimul segment nu e coruptie",
              not [f for f in os.listdir(srv.workdir) if ".corrupt" in f], os.listdir(srv.workdir))
        srv.stop()
        for path in aof_paths(srv.workdir):
            os.unlink(path)

        plant(srv, seg1=v4(1, ("SET", "a", "1")) + torn, seg2=v4(1, ("SET", "b", "1")))
        srv.wait_port_free()
        srv.start()
        got = Client(srv).cmd("MGET", "a", "b")
        check("PER-6: coada rupta in alt segment opreste redarea", got == ("array", [("bulk", b"1"), ("nil", None)]), got)
        kept = [f for f in os.listdir(srv.workdir) if ".corrupt" in f]
        check("PER-6: segmentele neredate raman pentru diagnostic", len(kept) == 2, os.listdir(srv.workdir))
    finally:
        srv.cleanup()


def sec_header_clock(check):
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    try:
        now = int(time.time() * 1000)
        plant(srv, seg1=v4((now + 300000) << 16))  # HLC: ms << 16
        srv.start()
        c = Client(srv)
        c.cmd("SET", "k", "local")
        r = c.cmd("CRDTMERGE", "k", "remote", str(now + 200000), "9")
        check("PER-6: versiunile noi sunt peste ceasul din header", "Ignored" in r[1], r)
    finally:
        srv.cleanup()


def sec_peer_after_rewrite(check):
    def node(node_id, port, peer_port):
        return Server(port=port, keep_dir_on_retry=True, env_extra={
            "SOMNIUM_NO_METRICS": "1", "SOMNIUM_NODE_ID": str(node_id), "SOMNIUM_PEERS": f"127.0.0.1:{peer_port}"})

    a, b = node(1, 6391, 6392), node(2, 6392, 6391)
    offset = os.path.join(a.workdir, "replication_127.0.0.1_6392.offset")
    try:
        a.start()
        b.start()
        ca = Client(a)
        ca.cmd("SET", "pre", "1")
        check("PER-6: pregatire, B are cheia", wait_until(lambda: Client(b).cmd("GET", "pre") == ("bulk", b"1")))
        time.sleep(1.2)  # pozitia se salveaza dupa confirmare

        def wipe_b():  # B isi pierde datele: orice retrimitere ar aduce cheia inapoi
            b.proc.kill()
            b.proc.communicate()
            for path in aof_paths(b.workdir):
                os.unlink(path)
            b.wait_port_free()
            b.start()

        wipe_b()
        rewrite(ca)
        ca.cmd("SET", "post", "1")
        cb = Client(b)
        check("PER-6: replicarea continua dupa rescriere",
              wait_until(lambda: cb.cmd("GET", "post") == ("bulk", b"1"), timeout=15))
        check("PER-6: un peer la zi nu primeste nimic din nou dupa rescriere", cb.cmd("GET", "pre")[0] == "nil")

        a.stop()
        with open(offset, "w") as f:
            f.write("appendonly.1.aof 40\n")  # segment sters cat peer-ul era oprit
        wipe_b()  # si frontiera lui A, sub care ar respinge cheia ca prea veche
        cb = Client(b)
        a.wait_port_free()
        a.start()
        check("PER-6: segmentul peer-ului a disparut -> primeste totul",
              wait_until(lambda: cb.cmd("GET", "pre") == ("bulk", b"1"), timeout=15))
    finally:
        a.cleanup()
        b.cleanup()


def cold_files(srv):
    return sorted(f for f in os.listdir(srv.workdir) if f.endswith(".cold") or f == "cold.bin")


def open_cold_files(srv):
    fds = f"/proc/{srv.proc.pid}/fd"
    return sorted(os.path.basename(p) for p in (os.readlink(os.path.join(fds, fd)) for fd in os.listdir(fds)
                                                if os.path.lexists(os.path.join(fds, fd))) if p.endswith(".cold"))


def sec_cold_per_room(check):
    # 0 chei pe camera: dupa fiecare comanda toate cheile ajung in cold storage
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "0"}, keep_dir_on_retry=True)
    try:
        for name in ("cold.bin", "room_gone.7.cold"):  # ramase de la o rulare sau versiune veche
            with open(os.path.join(srv.workdir, name), "wb") as f:
                f.write(b"x")
        srv.start()
        c = Client(srv)
        check("PER-7: fisierele cold vechi dispar la pornire", cold_files(srv) == [], cold_files(srv))
        for room in ("a", "b"):
            c.cmd("ROOM", room)
            c.cmd("SET", "k", "old")
            c.cmd("SET", "k", room)
        check("PER-7: un fisier pe camera", cold_files(srv) == ["room_a.1.cold", "room_b.1.cold"], cold_files(srv))
        check("PER-7: ROOM.HIBERNATE a", c.cmd("ROOM.HIBERNATE", "a") == ("ok", "OK"))
        check("PER-7: camera adormita nu tine descriptorul", open_cold_files(srv) == ["room_b.1.cold"], open_cold_files(srv))
        r = c.cmd("COMPACT")
        check("PER-7: COMPACT recupereaza din camera activa", r[0] == "int" and r[1] > 0, r)
        check("PER-7: doar generatia noua ramane", cold_files(srv) == ["room_a.1.cold", "room_b.2.cold"], cold_files(srv))
        check("PER-7: compactarea nu deschide fisierul camerei adormite",
              open_cold_files(srv) == ["room_b.2.cold"], open_cold_files(srv))
        rewrite(c)
        for when in ("dupa COMPACT", "dupa rescriere si SIGKILL"):
            for room in ("a", "b"):
                c.cmd("ROOM", room)
                check(f"PER-7: camera {room} {when}", c.cmd("GET", "k") == ("bulk", room.encode()))
            kill_restart(srv)
            c = Client(srv)
    finally:
        srv.cleanup()


def sec_cold_many_rooms(check):
    rooms = 40
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "0"}, keep_dir_on_retry=True)
    try:
        with open(os.path.join(srv.workdir, "appendonly.aof"), "wb") as f:
            f.write(AOF_V3 + b"".join(resp_cmd(f"r{i % rooms}", "SET", f"k{i}", str(i), "SOMNIUM-META", "0", "1", "1")
                                      for i in range(3 * rooms)))
        srv.start()
        c = Client(srv)
        check("PER-7: redarea evicteaza in fisierul fiecarei camere", len(cold_files(srv)) == rooms, len(cold_files(srv)))
        check("PER-7: redarea tine un singur fisier cold deschis", len(open_cold_files(srv)) <= 1, open_cold_files(srv))
        wrong = []
        for i in range(rooms):
            c.cmd("ROOM", f"r{i}")
            keys = [i, i + rooms, i + 2 * rooms]
            if c.cmd("MGET", *[f"k{k}" for k in keys])[1] != [("bulk", str(k).encode()) for k in keys]:
                wrong.append(i)
        check("PER-7: fiecare camera isi citeste cheile", not wrong, wrong)
    finally:
        srv.cleanup()


def room_states(c):
    states = {}
    for _, name in c.cmd("ROOMS")[1]:
        states[name.decode()] = c.cmd("ROOM.INFO", name)[1][1][1]
    return states


def sec_sleeping_rooms_stay_asleep(check):
    # 2 chei pe camera in RAM, restul in cold storage; ENV are un peer, deci si tombstone-uri
    srv = Server(env_extra={**ENV, "SOMNIUM_MAX_KEYS": "2"}, keep_dir_on_retry=True)
    rooms = [f"s{i}" for i in range(50)]
    old = str(int(time.time() * 1000) - 60000)
    try:
        srv.start()
        c = Client(srv)
        for room in rooms:
            c.cmd("ROOM", room)
            c.cmd("MSET", *[x for i in range(6) for x in (f"k{i}", f"{room}-{i}")])
            c.cmd("SET", "ttl", "v", "PX", "600000")
            c.cmd("CRDTMERGE", "ver", "new", str(int(time.time() * 1000)), "9")
            c.cmd("SET", "gone", "v")
            c.cmd("DEL", "gone")
            c.cmd("ROOM.HIBERNATE", room)
        c.cmd("ROOM", "default")
        c.cmd("SET", "d", "1")

        def verify(when):
            kill_restart(srv)
            c = Client(srv)
            states = room_states(c)
            check(f"PER-8: {when}: nicio camera adormita nu se incarca",
                  [r for r in rooms if states.get(r) != b"sleeping"] == [], states)
            check(f"PER-8: {when}: default e redata", c.cmd("GET", "d") == ("bulk", b"1"))
            wrong = []
            for room in rooms:
                c.cmd("ROOM", room)
                ok = c.cmd("MGET", *[f"k{i}" for i in range(6)])[1] == [("bulk", f"{room}-{i}".encode()) for i in range(6)]
                ok &= 0 < c.cmd("PTTL", "ttl")[1] <= 600000
                ok &= "Ignored" in c.cmd("CRDTMERGE", "ver", "stale", old, "9")[1]
                ok &= "Ignored" in c.cmd("CRDTMERGE", "gone", "stale", old, "9")[1] and c.cmd("GET", "gone")[0] == "nil"
                if not ok:
                    wrong.append(room)
                c.cmd("ROOM.HIBERNATE", room)
            check(f"PER-8: {when}: chei cold, termene, versiuni si stergeri intacte", not wrong, wrong)
            return c

        verify("dupa SIGKILL")
        c = verify("dupa trezire, hibernare si SIGKILL")
        rewrite(c)
        # segmentele pot ramane: peer-ul oprit din ENV le asteapta de la primul tick al replicatorului
        check("PER-10: checkpoint-ul reuseste", b"Checkpoint terminat" in server_log(srv), server_log(srv))
        verify("dupa rescrierea AOF si SIGKILL")
    finally:
        srv.cleanup()


def sec_tail_after_snapshot(check):
    srv = Server(env_extra={**ENV, "SOMNIUM_MAX_KEYS": "2"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c = Client(srv)
        c.cmd("ROOM", "x")
        c.cmd("MSET", *[x for i in range(6) for x in (f"k{i}", "old")])
        c.cmd("ROOM.HIBERNATE", "x")
        c.cmd("ROOM", "x")
        c.cmd("SET", "k0", "new")
        c.cmd("DEL", "k1")
        c.cmd("SET", "k9", "new")
        want = [("bulk", b"new"), ("nil", None)] + [("bulk", b"old")] * 4 + [("bulk", b"new")]
        for when in ("prima oara", "a doua oara"):  # a doua: snapshot-ul e tot cel vechi
            kill_restart(srv)
            c = Client(srv)
            c.cmd("ROOM", "x")
            got = c.cmd("MGET", *[f"k{i}" for i in range(6)], "k9")[1]
            check(f"PER-8: coada jurnalului se aplica peste snapshot, {when}", got == want, got)
        rewrite(c)
        kill_restart(srv)
        c = Client(srv)
        c.cmd("ROOM", "x")
        got = c.cmd("MGET", *[f"k{i}" for i in range(6)], "k9")[1]
        check("PER-10: camera activa la checkpoint vine din snapshot-ul nou", got == want, got)
    finally:
        srv.cleanup()


def sec_flipped_byte(check):
    srv = Server(env_extra={**ENV, "SOMNIUM_MAX_KEYS": "1"}, keep_dir_on_retry=True)
    snap = os.path.join(srv.workdir, "room_x.bin")

    def write(data):
        with open(snap, "wb") as f:
            f.write(data)

    try:
        srv.start()
        c = Client(srv)
        c.cmd("ROOM", "x")
        c.cmd("MSET", "a", "1", "b", "2")
        c.cmd("SET", "t", "3")
        c.cmd("DEL", "t")
        c.cmd("ROOM.HIBERNATE", "x")
        with open(snap, "rb") as f:
            good = f.read()
        c.cmd("ROOM", "default")
        missed = []
        for i in range(len(good)):
            write(good[:i] + bytes([good[i] ^ 0x01]) + good[i + 1:])
            if c.cmd("ROOM.WAKE", "x") != ("err", "ERR room snapshot unreadable"):
                missed.append(i)
                c.cmd("ROOM.HIBERNATE", "x")
        check(f"PER-8: fiecare din cei {len(good)} octeti schimbati e detectat", not missed, missed)
        os.unlink(snap)
        check("PER-8: un snapshot disparut nu trezeste o camera goala",
              c.cmd("ROOM.WAKE", "x") == ("err", "ERR room snapshot unreadable"))

        # la pornire: segment, offset, watermark, generatia cold, o valoare
        for i in (8, 16, 24, 32, len(good) - 12):
            write(good[:i] + bytes([good[i] ^ 0x01]) + good[i + 1:])
            kill_restart(srv)
            c = Client(srv)
            check(f"PER-8: octetul {i} stricat la pornire: doar camera e refuzata",
                  c.cmd("ROOM", "x")[0] == "err" and c.cmd("SET", "d", "1") == ("ok", "OK"))
            r = c.cmd("CRDTMERGE", f"fresh{i}", "v", str(int(time.time() * 1000)), "9")
            check(f"PER-8: octetul {i} stricat nu ajunge in watermark", "Converged" in r[1], r)
        write(good)
        kill_restart(srv)
        c = Client(srv)
        c.cmd("ROOM", "x")
        got = c.cmd("MGET", "a", "b", "t")
        check("PER-8: cu snapshot-ul refacut, camera e intreaga, si cheile cold",
              got == ("array", [("bulk", b"1"), ("bulk", b"2"), ("nil", None)]), got)
    finally:
        srv.cleanup()


def sec_cold_generations(check):
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "0"}, keep_dir_on_retry=True)
    saved = os.path.join(srv.workdir, "saved")

    def verify(what, want, files):
        c = Client(srv)
        c.cmd("ROOM", "x")
        got = [v for _, v in c.cmd("MGET", "k0", "k1", "k2")[1]]
        check(f"PER-8: {what}: valorile", got == want, got)
        check(f"PER-8: {what}: fisierele cold", cold_files(srv) == files, cold_files(srv))
        return c

    try:
        srv.start()
        c = Client(srv)
        c.cmd("ROOM", "x")
        c.cmd("MSET", "k0", "a", "k1", "a", "k2", "a")
        c.cmd("ROOM.HIBERNATE", "x")
        c.cmd("ROOM", "x")
        c.cmd("SET", "k0", "b")
        c.cmd("COMPACT")
        check("PER-8: compactarea pastreaza generatia numita de snapshot",
              cold_files(srv) == ["room_x.1.cold", "room_x.2.cold"], cold_files(srv))
        kill_restart(srv)
        c = verify("crash dupa compactare", [b"b", b"a", b"a"], ["room_x.1.cold"])
        c.cmd("COMPACT")
        os.mkdir(saved)
        shutil.copy(os.path.join(srv.workdir, "room_x.1.cold"), saved)
        c.cmd("ROOM.HIBERNATE", "x")
        check("PER-8: snapshot-ul nou sterge generatia veche", cold_files(srv) == ["room_x.2.cold"], cold_files(srv))
        # crash intre redenumirea snapshot-ului si stergerea generatiei vechi
        srv.proc.kill()
        srv.proc.communicate()
        shutil.copy(os.path.join(saved, "room_x.1.cold"), srv.workdir)
        srv.wait_port_free()
        srv.start()
        verify("crash inaintea stergerii", [b"b", b"a", b"a"], ["room_x.2.cold"])
    finally:
        srv.cleanup()


def sec_random_kills(check):
    # scrieri, hibernari si compactari la intamplare, cu SIGKILL la un moment oarecare:
    # tot ce a fost confirmat trebuie sa existe, iar comanda din zbor poate lipsi sau nu
    rng = random.Random(8)
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_MAX_KEYS": "3"}, keep_dir_on_retry=True)
    keys = [f"k{i}" for i in range(12)]
    model = {(r, k): None for r in ("a", "b") for k in keys}
    try:
        srv.start()
        wrong, n = [], 0
        for _ in range(25):
            c = Client(srv)
            killer = threading.Timer(rng.uniform(0.02, 0.25), srv.proc.kill)
            killer.start()
            pending = None
            try:
                while True:
                    room, key = rng.choice("ab"), rng.choice(keys)
                    pending = None
                    if c.cmd("ROOM", room)[0] != "ok":
                        raise AssertionError("camera refuzata")
                    for _ in range(rng.randint(1, 20)):
                        key, n = rng.choice(keys), n + 1
                        value = None if rng.random() < 0.3 else str(n).encode() * 50
                        pending = (room, key, value)
                        c.cmd("DEL", key) if value is None else c.cmd("SET", key, value)
                        model[room, key] = value
                    pending = None
                    c.cmd(*rng.choice([("ROOM.HIBERNATE", room), ("COMPACT",), ("REWRITEAOF",)]))
            except (ConnectionError, OSError):
                pass
            killer.join()
            srv.proc.communicate()
            srv.wait_port_free()
            srv.start()
            c = Client(srv)
            for room in "ab":
                c.cmd("ROOM", room)
                for key in keys:
                    got = c.cmd("GET", key)[1]
                    if pending and pending[:2] == (room, key) and got == pending[2]:
                        model[room, key] = got
                    elif got != model[room, key]:
                        wrong.append((room, key, got, model[room, key]))
        check(f"PER-8: 25 de SIGKILL-uri la intamplare, {n} scrieri: nimic pierdut, nimic inviat", not wrong, wrong[:3])
    finally:
        srv.cleanup()


def sec_log_missing(check):
    # fara jurnal, segmentele noi nu au voie sa primeasca numere pe care un snapshot le acopera
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    try:
        srv.start()
        kill_restart(srv)
        c = Client(srv)
        c.cmd("ROOM", "x")
        c.cmd("SET", "old", "1")
        c.cmd("ROOM.HIBERNATE", "x")
        srv.stop()
        srv.wait_port_free()
        os.mkdir(os.path.join(srv.workdir, "moved"))
        for n in [n for n in names(srv) if n.startswith("appendonly.")]:
            shutil.move(os.path.join(srv.workdir, n), os.path.join(srv.workdir, "moved", n))
        srv.start()
        c = Client(srv)
        c.cmd("ROOM", "x")
        c.cmd("SET", "new", "1")
        for when in ("dupa SIGKILL", "dupa inca unul"):
            kill_restart(srv)
            c = Client(srv)
            c.cmd("ROOM", "x")
            got = c.cmd("MGET", "old", "new")
            check(f"PER-8: jurnal disparut, {when}: nimic pierdut", got == ("array", [("bulk", b"1")] * 2), got)
        srv.stop()
        srv.wait_port_free()
        for n in [n for n in names(srv) if n.startswith("appendonly.")]:
            os.unlink(os.path.join(srv.workdir, n))
        plant(srv, seg1=v4(1))
        check("PER-8: un jurnal mai vechi decat snapshot-urile opreste pornirea", refused(srv))
    finally:
        srv.cleanup()


def sec_v2_snapshot(check):
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
    try:
        rec = struct.pack("<Q", 1) + b"k" + struct.pack("<Q", 2) + b"v2" + struct.pack("<qQI", 0, 7, 1)
        with open(os.path.join(srv.workdir, "room_x.bin"), "wb") as f:
            f.write(b"RSNP" + struct.pack("<IQ", 2, 1) + rec)
        with open(os.path.join(srv.workdir, "appendonly.aof"), "wb") as f:  # mai nou decat snapshot-ul
            f.write(AOF_V3 + resp_cmd("x", "SET", "tail", "1", "SOMNIUM-META", "0", "9", "1"))
        for when in ("citit", "rescris ca v3"):
            srv.start()
            c = Client(srv)
            c.cmd("ROOM", "x")
            got = c.cmd("MGET", "k", "tail")
            check(f"PER-8: snapshot v2 {when}, cu coada jurnalului", got == ("array", [("bulk", b"v2"), ("bulk", b"1")]), got)
            c.cmd("ROOM.HIBERNATE", "x")
            srv.stop()
            srv.wait_port_free()
    finally:
        srv.cleanup()


def pair(**env_a):
    def node(node_id, port, peer_port, **env):
        return Server(port=port, keep_dir_on_retry=True, env_extra={
            "SOMNIUM_NO_METRICS": "1", "SOMNIUM_NODE_ID": str(node_id), "SOMNIUM_PEERS": f"127.0.0.1:{peer_port}", **env})
    return node(1, 6391, 6392, **env_a), node(2, 6392, 6391)


def wipe(srv):
    for f in os.listdir(srv.workdir):
        if f.startswith(("appendonly.", "room_", "replication_")):
            os.unlink(os.path.join(srv.workdir, f))


def server_log(srv):
    with open(os.path.join(srv.workdir, "server.0.log"), "rb") as f:
        return f.read()


def segments(srv):  # segmentele incheiate, inca pe disc
    return names(srv)[:-1]


def sec_backlog(check):
    a, b = pair()
    try:
        a.start()
        b.start()
        ca = Client(a)
        ca.cmd("MSET", "pre", "1", "gone", "1")
        check("PER-9: pregatire", wait_until(lambda: Client(b).cmd("GET", "gone") == ("bulk", b"1")))
        time.sleep(1.2)
        b.stop()
        ca.cmd("DEL", "gone")
        ca.cmd("SET", "post1", "1")
        rewrite(ca)
        ca.cmd("SET", "post2", "1")
        rewrite(ca)
        kept = segments(a)
        check("PER-9: segmentele asteptate raman dupa doua checkpoint-uri", len(kept) == 2, names(a))
        kill_restart(a)
        check("PER-9: ...si dupa restart", segments(a)[:2] == kept, names(a))

        b.wait_port_free()
        b.start()
        cb = Client(b)
        check("PER-9: peer-ul oprit primeste diferenta, cu tot cu stergere",
              wait_until(lambda: cb.cmd("MGET", "pre", "gone", "post1", "post2")[1] ==
                         [("bulk", b"1"), ("nil", None), ("bulk", b"1"), ("bulk", b"1")], timeout=15))
        ca = Client(a)
        check("PER-9: segmentele primite se sterg", wait_until(lambda: ca.cmd("PING") and segments(a) == []), names(a))
        rewrite(ca)
        check("PER-9: un peer la zi nu tine segmentul abia inchis",
              wait_until(lambda: ca.cmd("PING") and segments(a) == []), names(a))
        time.sleep(1.2)

        # doar diferenta: B, golit cat e oprit, nu mai primeste ce avea confirmat
        b.stop()
        ca.cmd("SET", "post3", "1")
        rewrite(ca)
        wipe(b)
        b.wait_port_free()
        b.start()
        cb = Client(b)
        check("PER-9: diferenta ajunge", wait_until(lambda: cb.cmd("GET", "post3") == ("bulk", b"1"), timeout=15))
        time.sleep(1.2)
        got = cb.cmd("MGET", "pre", "post1", "post2")[1]
        check("PER-9: ...si nimic altceva", got == [("nil", None)] * 3, got)
    finally:
        a.cleanup()
        b.cleanup()


def sec_backlog_limit(check):
    limit = 100000
    a, b = pair(SOMNIUM_REPL_BACKLOG_BYTES=str(limit))
    try:
        a.start()
        b.start()
        ca = Client(a)
        ca.cmd("SET", "k", "0")
        check("PER-9: pregatire limita", wait_until(lambda: Client(b).cmd("GET", "k") == ("bulk", b"0")))
        time.sleep(1.2)
        b.stop()
        most = 0
        for i in range(8):
            for j in range(4):
                ca.cmd("SET", "k", f"{i}{j}" * 5000)
            rewrite(ca)
            most = max(most, sum(os.path.getsize(os.path.join(a.workdir, n)) for n in segments(a)))
        check("PER-9: un peer mort nu tine pe disc mai mult decat limita", 0 < most <= limit, most)
        numbers = sorted(int(n.split(".")[1]) for n in names(a))
        check("PER-9: sirul pastrat nu are goluri", numbers == list(range(numbers[0], numbers[-1] + 1)), numbers)
        b.wait_port_free()
        wipe(b)
        b.start()
        cb = Client(b)
        check("PER-9: peer-ul ramas in urma converge",
              wait_until(lambda: cb.cmd("GET", "k") == ("bulk", b"73" * 5000), timeout=40))
        a.stop()
        check("PER-9: log-ul spune ca segmentele s-au sters", b"SOMNIUM_REPL_BACKLOG_BYTES)" in server_log(a))
        check("PER-9: log-ul spune ca peer-ul trebuie golit", b"trebuie golit" in server_log(a))
    finally:
        a.cleanup()
        b.cleanup()


def sec_resync_from_snapshots(check):
    # 2 camere adormite, cu chei cold, si un jurnal golit de checkpoint: tot ce
    # primeste peer-ul despre ele vine din snapshot-uri (backlog 1: segmentele nu-l asteapta)
    a, b = pair(SOMNIUM_MAX_KEYS="2", SOMNIUM_REPL_BACKLOG_BYTES="1")
    try:
        a.start()
        ca = Client(a)
        for room in ("x", "y"):
            ca.cmd("ROOM", room)
            ca.cmd("MSET", *[v for i in range(6) for v in (f"k{i}", f"{room}{i}")])
            ca.cmd("SET", "ttl", "v", "PX", "600000")
            ca.cmd("CRDTMERGE", "foreign", "v", str(int(time.time() * 1000)), "9")
            ca.cmd("SET", "gone", "v")
            ca.cmd("DEL", "gone")
            ca.cmd("ROOM.HIBERNATE", room)
        ca.cmd("ROOM", "default")
        rewrite(ca)
        with open(aof_paths(a.workdir)[0], "rb") as f:
            check("PER-9: jurnalul nu mai are nimic", len(names(a)) == 1 and b"META" not in f.read(), names(a))
        kill_restart(a)
        ca = Client(a)
        ca.cmd("SET", "tail", "1")
        check("PER-9: camerele sunt adormite la sursa", room_states(ca).get("x") == b"sleeping", room_states(ca))

        b.start()
        cb = Client(b)
        old = str(int(time.time() * 1000) - 60000)
        for room in ("x", "y"):
            cb.cmd("ROOM", room)
            want = [("bulk", f"{room}{i}".encode()) for i in range(6)]
            check(f"PER-9: camera {room} ajunge la peer-ul gol, cu cheile cold",
                  wait_until(lambda: cb.cmd("MGET", *[f"k{i}" for i in range(6)])[1] == want, timeout=20))
            check(f"PER-9: {room}: termenul", 0 < cb.cmd("PTTL", "ttl")[1] <= 600000)
            check(f"PER-9: {room}: stergerea", wait_until(
                lambda: "Ignored" in cb.cmd("CRDTMERGE", "gone", "stale", old, "1")[1]))
            check(f"PER-9: {room}: scrierile altui nod nu se trimit mai departe", cb.cmd("GET", "foreign")[0] == "nil")
        cb.cmd("ROOM", "default")
        check("PER-9: jurnalul de dupa snapshot-uri", wait_until(lambda: cb.cmd("GET", "tail") == ("bulk", b"1"), timeout=15))
        check("PER-9: resincronizarea nu trezeste camerele sursei", room_states(ca).get("x") == b"sleeping", room_states(ca))

        # pozitia e salvata: dupa restart pleaca doar scrierile noi, iar o camera trimisa din
        # snapshot isi trimite in continuare jurnalul
        time.sleep(1.2)
        kill_restart(a)
        ca = Client(a)
        ca.cmd("ROOM", "x")
        ca.cmd("SET", "k0", "new")
        ca.cmd("DEL", "k1")
        cb.cmd("ROOM", "x")
        check("PER-9: scrierile si stergerile de dupa resincronizare", wait_until(
            lambda: cb.cmd("MGET", "k0", "k1")[1] == [("bulk", b"new"), ("nil", None)], timeout=20))
        check("PER-9: o singura resincronizare", b"trebuie golit" not in server_log(a))
    finally:
        a.cleanup()
        b.cleanup()


def sec_resync_memory(check):
    # SOLO-9: camera pleaca la peer in flux; inainte, sursa o incarca toata in RAM
    # (backlog 1: totul vine din snapshot, iar sursa nu reciteste jurnalul la restart)
    a, b = pair(SOMNIUM_REPL_BACKLOG_BYTES="1", SOMNIUM_AOF_REWRITE_MIN_BYTES="1000000000")
    a.env_extra["ASAN_OPTIONS"] = os.environ.get("ASAN_OPTIONS", "") + ":quarantine_size_mb=1"
    n, value = 20000, b"v" * 10000  # 200 MB

    def peak():
        with open(f"/proc/{a.proc.pid}/status") as f:
            return int(next(ln for ln in f if ln.startswith("VmHWM")).split()[1]) >> 10

    try:
        a.start()
        ca = Client(a)
        ca.cmd("ROOM", "big")
        for i in range(0, n, 500):
            pipeline(ca, [("SET", f"k{k}", value) for k in range(i, i + 500)])
        got = ca.cmd("ROOM.HIBERNATE", "big")
        check("SOLO-9: pregatire", got == ("ok", "OK"), got)
        rewrite(ca)
        kill_restart(a)
        before = peak()
        b.start()
        cb = Client(b)
        cb.cmd("ROOM", "big")
        check("SOLO-9: camera de 200 MB ajunge la peer", wait_until(
            lambda: cb.cmd("EXISTS", *[f"k{k}" for k in range(0, n, 100)]) == ("int", n // 100), timeout=60))
        grown = peak() - before
        check("SOLO-9: sursa creste cu mai putin de 32 MB", grown < 32, f"{grown} MB")
    finally:
        a.cleanup()
        b.cleanup()


def sec_resync_bad_rooms(check):
    a, b = pair(SOMNIUM_MAX_KEYS="1")
    try:
        a.start()
        ca = Client(a)
        for room in ("bad", "nocold", "ok"):
            ca.cmd("ROOM", room)
            ca.cmd("MSET", "k1", room, "k2", room, "k3", room)
            ca.cmd("ROOM.HIBERNATE", room)
        with open(os.path.join(a.workdir, "room_bad.bin"), "r+b") as f:
            f.seek(-9, 2)
            f.write(b"!")
        os.unlink(os.path.join(a.workdir, "room_nocold.1.cold"))
        b.start()
        cb = Client(b)
        for room in ("ok", "bad", "nocold"):  # ultimele doua: din jurnal, care le are inca
            cb.cmd("ROOM", room)
            check(f"PER-9: camere stricate la sursa: {room} converge",
                  wait_until(lambda: cb.cmd("MGET", "k1", "k2", "k3")[1] == [("bulk", room.encode())] * 3, timeout=40))
    finally:
        a.cleanup()
        b.cleanup()


def sec_old_formats(check):
    # versiunile vechi scriau comanda asa cum a trimis-o clientul
    v2 = [("default", "set", "k", "1"), ("other", "SET", "k", "2"), ("default", "set", "gone", "1"), ("default", "del", "gone")]
    v1 = [("SET", "set", "1"), ("set", "k", "1"), ("SET", "gone", "1"), ("del", "gone")]  # prima cheie: "set"
    for name, records, key in (("v2", v2, "k"), ("v1", v1, "set")):
        srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1"}, keep_dir_on_retry=True)
        try:
            with open(os.path.join(srv.workdir, "appendonly.aof"), "wb") as f:
                f.write(b"".join(resp_cmd(*r) for r in records))
            srv.start()
            c = Client(srv)
            got = c.cmd("MGET", key, "k", "gone")
            check(f"AOF {name} cu litere mici: datele se citesc",
                  got == ("array", [("bulk", b"1"), ("bulk", b"1"), ("nil", None)]), got)
            if name == "v2":
                c.cmd("ROOM", "other")
                check("AOF v2 cu litere mici: camera se pastreaza", c.cmd("GET", "k") == ("bulk", b"2"))
            c.close()
        finally:
            srv.cleanup()


def sec_huge_clock_offset(check):
    srv = Server(env_extra={**ENV, "SOMNIUM_MAX_CLOCK_OFFSET_MS": str(2**63 - 1)})
    try:
        srv.start()
        c = Client(srv)
        now = str(int(time.time() * 1000))
        reply = c.cmd("CRDTMERGE", "k", "v", now, "2")
        check("SOMNIUM_MAX_CLOCK_OFFSET_MS urias: merge-ul e acceptat", reply == ("ok", "OK (State Converged)"), reply)
        reply = c.cmd("REPLFRONTIER", "2", now)
        check("SOMNIUM_MAX_CLOCK_OFFSET_MS urias: frontiera e acceptata", reply == ("ok", "OK"), reply)
        c.close()
    finally:
        srv.cleanup()


def sec_mset_repeated_key(check):
    a, b = pair()
    try:
        a.start()
        b.start()
        ca, cb = Client(a), Client(b)
        ca.cmd("MSET", "k", "1", "other", "x", "k", "2")
        ca.cmd("SET", "last", "1")
        wait_until(lambda: cb.cmd("GET", "last")[0] == "bulk", 30)
        got = [x.cmd("MGET", "k", "other") for x in (ca, cb)]
        check("MSET cu o cheie repetata: aceeasi valoare pe ambele noduri",
              got == [("array", [("bulk", b"2"), ("bulk", b"x")])] * 2, got)
    finally:
        a.cleanup()
        b.cleanup()


def sec_big_record(check):
    # peer-ul confirma tot pana la primul CRDTMERGE, apoi doar numara ce mai vine in acelasi batch
    peer = socket.create_server(("127.0.0.1", 6393))
    srv = Server(keep_dir_on_retry=True, env_extra={**ENV, "SOMNIUM_PEERS": "127.0.0.1:6393"})
    got = []

    def serve():
        s, _ = peer.accept()
        with s:
            s.settimeout(30)
            while b"CRDTMERGE" not in (data := s.recv(1 << 16)):
                if not data:
                    return
                s.sendall(b"+OK\r\n")
            total = len(data)
            s.settimeout(1.5)
            try:
                while data := s.recv(1 << 20):
                    total += len(data)
            except TimeoutError:
                pass
            got.append(total)

    try:
        srv.start()
        c = Client(srv)
        c.s.settimeout(60)
        c.cmd("SET", "big", b"x" * (5 << 20))
        for i in range(40):
            c.cmd("SET", f"k{i}", b"x" * (1 << 20))
        c.close()
        srv.stop()
        srv.wait_port_free()
        peer.close()  # si conexiunile ramase de la prima pornire
        peer = socket.create_server(("127.0.0.1", 6393))
        t = threading.Thread(target=serve)
        t.start()
        srv.start()
        t.join(60)
        check("o inregistrare de 5 MB nu trimite tot restul jurnalului deodata",
              got and 5 << 20 < got[0] < 20 << 20, got)
    finally:
        srv.cleanup()
        peer.close()


if __name__ == "__main__":
    fails = []
    run_with_retry(sec_tomb_cleared_on_replay, fails)
    run_with_retry(sec_unreadable_snapshot, fails)
    run_with_retry(sec_no_hibernate_while_imaging, fails)
    run_with_retry(sec_cold_read_error, fails)
    run_with_retry(sec_unreadable_aof, fails)
    run_with_retry(sec_startup_rewrite_fails, fails)
    run_with_retry(sec_biggest_mset, fails)
    run_with_retry(sec_reopened_aof_size, fails)
    run_with_retry(sec_room_refused, fails)
    run_with_retry(sec_upgrade, fails)
    run_with_retry(sec_checkpoint_crash_points, fails)
    run_with_retry(sec_old_base, fails)
    run_with_retry(sec_kill_while_imaging, fails)
    run_with_retry(sec_bounded_log, fails)
    run_with_retry(sec_sliced_checkpoint, fails)
    run_with_retry(sec_rehash_while_copying, fails)
    run_with_retry(sec_copy_keeps_up, fails)
    run_with_retry(sec_image_within_budget, fails)
    run_with_retry(sec_segment_rules, fails)
    run_with_retry(sec_header_clock, fails)
    run_with_retry(sec_peer_after_rewrite, fails)
    run_with_retry(sec_cold_per_room, fails)
    run_with_retry(sec_cold_many_rooms, fails)
    run_with_retry(sec_sleeping_rooms_stay_asleep, fails)
    run_with_retry(sec_tail_after_snapshot, fails)
    run_with_retry(sec_flipped_byte, fails)
    run_with_retry(sec_cold_generations, fails)
    run_with_retry(sec_random_kills, fails)
    run_with_retry(sec_log_missing, fails)
    run_with_retry(sec_v2_snapshot, fails)
    run_with_retry(sec_backlog, fails)
    run_with_retry(sec_backlog_limit, fails)
    run_with_retry(sec_resync_from_snapshots, fails)
    run_with_retry(sec_resync_memory, fails)
    run_with_retry(sec_resync_bad_rooms, fails)
    run_with_retry(sec_old_formats, fails)
    run_with_retry(sec_huge_clock_offset, fails)
    run_with_retry(sec_mset_repeated_key, fails)
    run_with_retry(sec_big_record, fails)
    report(fails, "persist")
