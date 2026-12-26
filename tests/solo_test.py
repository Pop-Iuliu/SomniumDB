"""SOLO: cate thread-uri ruleaza codul serverului, cu totul pornit, si exporterul pe bucla."""

import os
import socket
import time
import urllib.request

from common import Server, Client, report, run_with_retry

THREADS = 4  # scade cu fiecare pas din singlethreadprogress.md, pana la 1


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
        check(f"{THREADS} thread-uri cu /metrics, everysec, doi peers si un checkpoint", len(most) == THREADS, most)
        c.close()
    finally:
        srv.cleanup()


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


if __name__ == "__main__":
    fails = []
    run_with_retry(sec_threads, fails)
    run_with_retry(sec_metrics_on_loop, fails)
    report(fails, "solo")
