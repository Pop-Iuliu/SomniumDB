#include "watchdog.h"
#include <chrono>

Watchdog::Watchdog(Database& database) : db(database), running(false) {}

void Watchdog::start() {
    running = true;
    // expirarea cheilor, la ~5s
    worker = std::thread([this]() {
        int tick = 0;
        while (running) {
            std::this_thread::sleep_for(std::chrono::milliseconds(500));

            if (running && ++tick % 10 == 0) {
                db.clean_expired_keys();
            }
        }
    });
}

void Watchdog::stop() {
    running = false;
    if (worker.joinable()) {
        worker.join();
    }
}

Watchdog::~Watchdog() {
    stop();
}