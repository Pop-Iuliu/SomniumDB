#include "exporter.h"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <iostream>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include "metrics.h"

int listen_metrics(const int port, const std::string& bind_ip) {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    // SEC-8: ca listenerul principal, implicit doar localhost
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);

    if (inet_pton(AF_INET, bind_ip.c_str(), &address.sin_addr) != 1 ||
        bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
        std::cerr << "[Metrics] Eroare: Nu s-a putut face bind pe " << bind_ip << ":" << port << "!\n";
        close(fd);
        return -1;
    }
    if (listen(fd, 3) < 0) {
        std::cerr << "[Metrics] Eroare: Nu s-a putut porni listen!\n";
        close(fd);
        return -1;
    }

    std::cout << "[Metrics] Prometheus exporter asculta pe " << bind_ip << ":" << port << "...\n";
    return fd;
}

static std::string metrics_page() {
    return
        "# HELP db_keys_in_ram Total keys currently in memory\n"
        "# TYPE db_keys_in_ram gauge\n"
        "db_keys_in_ram " + std::to_string(global_metrics.keys_in_ram.load()) + "\n"
        "# HELP db_resident_bytes Estimated bytes of keys and values resident in RAM\n"
        "# TYPE db_resident_bytes gauge\n"
        "db_resident_bytes " + std::to_string(global_metrics.resident_bytes.load()) + "\n"
        "# HELP db_tombstones Versioned delete markers not yet garbage-collected\n"
        "# TYPE db_tombstones gauge\n"
        "db_tombstones " + std::to_string(global_metrics.tombstones.load()) + "\n"
        "# HELP db_total_gets Total GET commands\n"
        "# TYPE db_total_gets counter\n"
        "db_total_gets " + std::to_string(global_metrics.total_gets.load()) + "\n"
        "# HELP db_total_sets Total SET commands\n"
        "# TYPE db_total_sets counter\n"
        "db_total_sets " + std::to_string(global_metrics.total_sets.load()) + "\n"
        "# HELP db_cache_hits Total successful memory reads\n"
        "# TYPE db_cache_hits counter\n"
        "db_cache_hits " + std::to_string(global_metrics.cache_hits.load()) + "\n"
        "# HELP db_keys_evicted Total keys sent to Cold Storage\n"
        "# TYPE db_keys_evicted counter\n"
        "db_keys_evicted " + std::to_string(global_metrics.keys_evicted.load()) + "\n"
        "# HELP db_cold_file_bytes Current size of the cold storage file\n"
        "# TYPE db_cold_file_bytes gauge\n"
        "db_cold_file_bytes " + std::to_string(global_metrics.cold_file_bytes.load()) + "\n"
        "# HELP db_cold_obsolete_bytes Cold storage bytes no longer referenced by the index\n"
        "# TYPE db_cold_obsolete_bytes gauge\n"
        "db_cold_obsolete_bytes " + std::to_string(global_metrics.cold_obsolete_bytes.load()) + "\n"
        "# HELP db_cold_reclaimed_bytes Total bytes reclaimed by cold storage compaction\n"
        "# TYPE db_cold_reclaimed_bytes counter\n"
        "db_cold_reclaimed_bytes " + std::to_string(global_metrics.cold_reclaimed_bytes.load()) + "\n"
        "# HELP db_aof_bytes Current size of the append-only file\n"
        "# TYPE db_aof_bytes gauge\n"
        "db_aof_bytes " + std::to_string(global_metrics.aof_bytes.load()) + "\n"
        "# HELP db_aof_checkpoint_bytes Size of the last checkpoint (0 = none since startup)\n"
        "# TYPE db_aof_checkpoint_bytes gauge\n"
        "db_aof_checkpoint_bytes " + std::to_string(global_metrics.aof_checkpoint_bytes.load()) + "\n"
        "# HELP db_aof_synced_bytes Durable prefix of the current AOF generation\n"
        "# TYPE db_aof_synced_bytes gauge\n"
        "db_aof_synced_bytes " + std::to_string(global_metrics.aof_synced_bytes.load()) + "\n"
        "# HELP db_aof_pending_bytes Appended bytes not yet covered by a successful fdatasync\n"
        "# TYPE db_aof_pending_bytes gauge\n"
        "db_aof_pending_bytes " + std::to_string(global_metrics.aof_pending_bytes.load()) + "\n"
        "# HELP db_aof_generation AOF file generation; completions from an older generation are ignored\n"
        "# TYPE db_aof_generation gauge\n"
        "db_aof_generation " + std::to_string(global_metrics.aof_generation.load()) + "\n"
        "# HELP db_aof_sync_inflight 1 while an everysec fdatasync is running outside the append lock\n"
        "# TYPE db_aof_sync_inflight gauge\n"
        "db_aof_sync_inflight " + std::to_string(global_metrics.aof_sync_inflight.load()) + "\n"
        "# HELP db_aof_sync_age_ms Age of the last successful sync; grows while storage stalls\n"
        "# TYPE db_aof_sync_age_ms gauge\n"
        "db_aof_sync_age_ms " + std::to_string(aof_sync_age_ms() < 0 ? 0 : aof_sync_age_ms()) + "\n"
        "# HELP db_aof_sync_duration_us Duration of the last sync attempt, including test delay\n"
        "# TYPE db_aof_sync_duration_us gauge\n"
        "db_aof_sync_duration_us " + std::to_string(global_metrics.aof_sync_duration_us.load()) + "\n"
        "# HELP db_aof_sync_overruns Sync attempts that took longer than the target interval\n"
        "# TYPE db_aof_sync_overruns counter\n"
        "db_aof_sync_overruns " + std::to_string(global_metrics.aof_sync_overruns.load()) + "\n"
        "# HELP db_aof_append_lock_wait_us Time the last append spent waiting for the AOF mutex\n"
        "# TYPE db_aof_append_lock_wait_us gauge\n"
        "db_aof_append_lock_wait_us " + std::to_string(global_metrics.aof_append_lock_wait_us.load()) + "\n"
        "# HELP db_aof_append_lock_waits_slow Appends that waited at least 50ms for the AOF mutex\n"
        "# TYPE db_aof_append_lock_waits_slow counter\n"
        "db_aof_append_lock_waits_slow " + std::to_string(global_metrics.aof_append_lock_waits_slow.load()) + "\n"
        "# HELP db_peer_phi Phi accrual suspicion level per replication peer\n"
        "# TYPE db_peer_phi gauge\n"
        "# HELP db_peer_lag_bytes AOF bytes not yet acknowledged by the peer\n"
        "# TYPE db_peer_lag_bytes gauge\n" + peers_report(true);
}

io::Job serve_metrics(io::EventLoop& loop, const int listen_fd) {
    using namespace std::chrono_literals;
    for (;;) {
        const int client = co_await loop.accept(listen_fd);
        if (client < 0) {
            co_await loop.sleep(100ms);
            continue;
        }

        // un scraper inactiv sau lent e abandonat dupa o secunda, nu blocheaza exporterul
        co_await loop.poll(client, POLLIN, 1s);
        char request[1024];
        recv(client, request, sizeof(request), 0); // orice ar cere, raspunsul e acelasi

        const std::string body = metrics_page();
        const std::string response =
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/plain\r\n"
            "Content-Length: " + std::to_string(body.length()) + "\r\n"
            "Connection: close\r\n\r\n" + body;

        size_t sent = 0;
        while (sent < response.size()) {
            const ssize_t n = send(client, response.data() + sent, response.size() - sent, MSG_NOSIGNAL);
            if (n > 0) {
                sent += n;
                continue;
            }
            if (errno != EAGAIN) break;
            const int writable = co_await loop.poll(client, POLLOUT, 1s);
            if (writable < 0) break;
        }
        close(client);
    }
}
