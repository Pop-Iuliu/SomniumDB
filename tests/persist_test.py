"""Persistenta: checkpoint + WAL (persistenceprogress.md).

PER-1: replay-ul sterge tombstone-ul unei chei scrise din nou. Cu peer-i,
SET, DEL, SET, restart lasa tombstone-ul in RAM; rescrierea pune DEL-ul dupa
valoare, deci urmatorul restart pierdea cheia.
"""

import time

from common import Client, Server, report, run_with_retry

# peer-ul nu raspunde niciodata: watermark-ul ramane 0, tombstone-urile raman
ENV = {"SOMNIUM_NO_METRICS": "1", "SOMNIUM_NODE_ID": "1", "SOMNIUM_PEERS": "127.0.0.1:1"}


def kill_restart(srv):
    srv.proc.kill()
    srv.proc.communicate()
    srv.wait_port_free()
    srv.start()


def rewrite(c):
    c.cmd("REWRITEAOF")
    deadline = time.time() + 15
    while b"Rescriere AOF: in curs" in c.cmd("INFO")[1] and time.time() < deadline:
        time.sleep(0.05)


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


if __name__ == "__main__":
    fails = []
    run_with_retry(sec_tomb_cleared_on_replay, fails)
    report(fails, "persist")
