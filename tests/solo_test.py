"""SOLO: cate thread-uri ruleaza codul serverului, cu totul pornit, si exporterul pe bucla."""

import os
import socket
import time
import urllib.request

from common import Server, Client, report, resp_cmd, run_with_retry, wait_until

THREADS = 1


def threads(pid):
    """Fara iou-wrk-*: sunt ale kernelului si nu ruleaza codul nostru."""
    names = []
    for t in os.listdir(f"/proc/{pid}/task"):
        try:
            with open(f"/proc/{pid}/task/{t}/comm") as f:
                names.append(f.read().strip())
        except OSError:
            pass  # s-a terminat intre timp
    return [n for n in names if not n.startswith("iou-wrk")]


def sec_threads(check):
    srv = Server(env_extra={"SOMNIUM_PEERS": "127.0.0.1:1,127.0.0.1:2", "SOMNIUM_SNAPSHOT_DELAY_MS": "1500"})
    try:
        srv.start()
        c = Client(srv)
        c.cmd("SET", "a", "1")
        c.cmd("REWRITEAOF")
        most = []
        deadline = time.time() + 1.2  # cat se scrie snapshot-ul
        while time.time() < deadline:
            most = max(most, threads(srv.proc.pid), key=len)
            time.sleep(0.02)
        check(f"{THREADS} thread cu /metrics, everysec, doi peers si un checkpoint", len(most) == THREADS, most)
        c.close()
    finally:
        srv.cleanup()


def sec_silent_peer(check):
    # un peer care accepta conexiunea si nu raspunde niciodata nu intarzie comenzile sau celalalt peer
    silent = socket.create_server(("127.0.0.1", 0))
    b = Server(port=6392, env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_NODE_ID": "2"})
    a = Server(port=6391, env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_NODE_ID": "1",
                                     "SOMNIUM_PEERS": f"127.0.0.1:{silent.getsockname()[1]},127.0.0.1:6392"})
    try:
        b.start()
        a.start()
        ca, cb = Client(a), Client(b)
        worst = slowest = 0
        for i in range(8):  # ~4 s: silent trece prin timpul lui de asteptare (2 s)
            ca.cmd("SET", f"k{i}", "x" * 1000)
            t0 = time.time()
            while cb.cmd("GET", f"k{i}")[0] != "bulk" and time.time() - t0 < 10:
                t1 = time.time()
                ca.cmd("PING")
                worst = max(worst, time.time() - t1)
                time.sleep(0.002)
            slowest = max(slowest, time.time() - t0)
        check("peer mut: celalalt primeste scrierile la timp", slowest < 1.5, f"{slowest:.2f}s")
        check("peer mut: PING nu asteapta", worst < 0.2, f"{worst * 1000:.0f}ms")
    finally:
        a.cleanup()
        b.cleanup()
        silent.close()


def sec_metrics_on_loop(check):
    srv = Server()
    try:
        srv.start()
        c = Client(srv)
        idle = [socket.create_connection(("127.0.0.1", 9090)) for _ in range(2)]  # nu trimit nimic
        worst = 0
        deadline = time.time() + 1.5
        while time.time() < deadline:
            t0 = time.time()
            c.cmd("PING")
            worst = max(worst, time.time() - t0)
        check("conexiuni inactive pe 9090 nu intarzie comenzile", worst < 0.2, f"{worst * 1000:.0f}ms")
        body = urllib.request.urlopen("http://127.0.0.1:9090/metrics", timeout=5).read()
        check("scrape dupa conexiunile inactive", b"db_keys_in_ram" in body)
        for s in idle:
            s.close()

        # unul care inchide fara sa citeasca nu opreste exporterul (SIGPIPE, ECONNRESET)
        for _ in range(20):
            s = socket.create_connection(("127.0.0.1", 9090))
            s.sendall(b"GET /metrics HTTP/1.1\r\n\r\n")
            s.close()
        body = urllib.request.urlopen("http://127.0.0.1:9090/metrics", timeout=5).read()
        check("scrape dupa conexiuni inchise devreme", b"db_keys_in_ram" in body)
        c.close()
    finally:
        srv.cleanup()


def sec_idle_room(check):
    # o camera nefolosita se salveaza pe bucla: nimeni nu asteapta, iar o comanda o tine treaza
    srv = Server(env_extra={"SOMNIUM_NO_METRICS": "1", "SOMNIUM_SNAPSHOT_DELAY_MS": "1500"}, keep_dir_on_retry=True)
    try:
        srv.start()
        c, other = Client(srv), Client(srv)

        def state(room):
            return other.cmd("ROOM.INFO", room)[1][1][1]

        def timed(client, *args):
            t0 = time.time()
            return client.cmd(*args), time.time() - t0

        for room in ("used", "bad"):
            c.cmd("ROOM", room)
            c.cmd("MSET", "k", room, "n", "0")
        os.mkdir(os.path.join(srv.workdir, "room_bad.bin"))  # rename-ul snapshot-ului esueaza
        c.cmd("ROOM", "used")

        check("camera nefolosita se salveaza", wait_until(lambda: state("used") == b"hibernating", 25, 0.02))
        c.s.sendall(resp_cmd("GET", "k"))
        t0 = time.time()
        pong, ping_s = timed(other, "PING")
        got, get_s = c.read_reply(), time.time() - t0
        check("cat se salveaza: PING din alta camera nu asteapta", pong == ("ok", "PONG") and ping_s < 0.1, ping_s)
        check("cat se salveaza: GET in camera ei nu asteapta", got == ("bulk", b"used") and get_s < 0.1, (got, get_s))
        check("comanda o tine treaza", state("used") == b"active")
        busy = [other.cmd("ROOM.HIBERNATE", "used"), other.cmd("COMPACT")]
        check("cat se salveaza: ROOM.HIBERNATE si COMPACT refuzate", all(r[0] == "err" for r in busy), busy)
        check("cat se salveaza: REWRITEAOF asteapta dupa ea", other.cmd("REWRITEAOF")[0] == "ok")
        c.cmd("SET", "n", "1")
        check("checkpoint-ul de dupa ea se termina (camera bad esueaza)",
              wait_until(lambda: b"Rescriere AOF: inactiva" in other.cmd("INFO")[1], 10))
        time.sleep(0.1)
        check("...si tot treaza e", state("used") == b"active")

        check("salvare esuata: camera ramane activa", wait_until(
            lambda: b"Hibernare esuata pentru camera 'bad'" in open(srv._log.name, "rb").read(), 25))
        check("nefolosita din nou: adoarme", wait_until(lambda: state("used") == b"sleeping", 30))
        other.cmd("ROOM", "bad")
        check("salvare esuata: cheile sunt in RAM", other.cmd("GET", "k") == ("bulk", b"bad"))

        srv.proc.kill()
        srv.proc.communicate()
        srv.wait_port_free()
        srv.start()
        c = Client(srv)
        c.cmd("ROOM", "used")
        check("dupa SIGKILL: scrierea din timpul salvarii exista",
              c.cmd("MGET", "k", "n") == ("array", [("bulk", b"used"), ("bulk", b"1")]))
    finally:
        srv.cleanup()


if __name__ == "__main__":
    fails = []
    run_with_retry(sec_threads, fails)
    run_with_retry(sec_silent_peer, fails)
    run_with_retry(sec_metrics_on_loop, fails)
    run_with_retry(sec_idle_room, fails)
    report(fails, "solo")
