#pragma once

#include <cstdint>
#include <string>

// o pozitie in jurnal: capatul unei inregistrari, (numarul segmentului, offset)
struct LogPosition {
    uint64_t segment = 0;
    uint64_t offset = 0;
    auto operator<=>(const LogPosition&) const = default;
};

struct Record {
    std::string value;
    long long expire_at;
    Record() : expire_at(0) {}
    Record(std::string v, const long long e) : value(std::move(v)), expire_at(e) {}
    uint64_t timestamp_ms{0};
    uint32_t node_id{1};

    bool expired(const long long now_ms) const { return expire_at > 0 && now_ms > expire_at; }
};

