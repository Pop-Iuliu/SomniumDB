// PER-8: fuzzing pentru formatul snapshot-urilor, citit la trezirea unei camere.
// Build si rulare: jobul `fuzz` din .github/workflows/ci.yml.
// Fiecare input se incearca asa cum e, si ca v3 cu suma corecta: altfel suma ar respinge
// aproape orice, iar parserul de dupa ea n-ar mai fi atins.
#include <string>
#include "../src/storage/snapshot_manager.h"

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
    }
    return 0;
}
