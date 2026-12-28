// PER-8: fuzzing pentru formatul snapshot-urilor, citit la trezirea unei camere.
// Build si rulare: jobul `fuzz` din .github/workflows/ci.yml.
// Fiecare input se incearca asa cum e, si ca v3 cu suma corecta: altfel suma ar respinge
// aproape orice, iar parserul de dupa ea n-ar mai fi atins.
#include <algorithm>
#include <cstdlib>
#include <string>
#include "../src/storage/snapshot_manager.h"

// SOLO-9: intrarile citite cu o fereastra care creste cu cate `step` octeti, ca text
static std::string read_in_windows(const std::string& input, const size_t step) {
    using Status = SnapshotReader::Status;
    SnapshotReader reader;
    SnapshotReader::Entry e;
    std::string out;
    std::string_view window = std::string_view(input).substr(0, step);
    const auto more = [&] {
        const size_t begin = window.data() - input.data(), end = begin + window.size();
        window = std::string_view(input).substr(begin, window.size() + step);
        return end < input.size();
    };
    Status st;
    while ((st = reader.header(window)) == Status::NeedMore && (reader = {}, more())) {}
    if (st != Status::Complete) return "header";
    for (;;) {
        while ((st = reader.next(window, &e)) == Status::NeedMore && more()) {}
        if (st != Status::Complete) return out + std::to_string(static_cast<int>(st));
        out += std::to_string(static_cast<int>(e.kind)) + e.key + '|';
        if (e.kind == SnapshotReader::Entry::Kind::Cold) out += std::to_string(e.ref.off) + '|' + std::to_string(e.ref.len);
        else out += e.record.value + '|' + std::to_string(e.record.expire_at) + '|' + std::to_string(e.record.timestamp_ms) +
                    '|' + std::to_string(e.record.node_id);
    }
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, const size_t size) {
    static PoolAllocator<Record, 1024> pool;
    const std::string raw(reinterpret_cast<const char*>(data), size);
    std::string v3 = std::string("RSNP\3\0\0\0", 8) + raw;
    const uint64_t sum = SnapshotManager::checksum(v3);
    v3.append(reinterpret_cast<const char*>(&sum), sizeof(sum));

    for (const std::string& input : {raw, v3}) {
        Room room("f");
        uint64_t watermark = 0;
        SnapshotManager::parse(input, room, pool, &watermark);
        for (const auto& [key, r] : room.keys) pool.destroy(r);
        const size_t step = 1 + (size ? data[size - 1] % 32 : 0);
        if (read_in_windows(input, step) != read_in_windows(input, input.size() + 1)) abort();
    }
    return 0;
}
