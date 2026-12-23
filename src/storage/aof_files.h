#pragma once

// PER-6: fisierele jurnalului. appendonly.<n>.aof e segmentul n, iar
// appendonly.<n>.base.aof tine starea care inlocuieste tot pana la segmentul n,
// inclusiv (o scriau versiunile de dinainte de PER-10; se citeste ca un segment).
// appendonly.aof, din versiunile vechi, e segmentul 0. Fara manifest: ordinea e in nume, iar
// stergerile merg de la cel mai vechi, deci lista directorului ajunge.

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>
#include "fs_util.h"

struct AofFile {
    uint64_t number = 0;
    bool base = false;

    std::string path() const {
        if (number == 0 && !base) return "appendonly.aof";
        return "appendonly." + std::to_string(number) + (base ? ".base.aof" : ".aof");
    }

    static std::optional<AofFile> parse(const std::string& name) {
        constexpr std::string_view prefix = "appendonly.";
        AofFile file;
        if (name == file.path()) return file;
        if (!name.starts_with(prefix)) return std::nullopt;
        file.base = name.ends_with(".base.aof");
        const std::string digits = name.substr(prefix.size(), name.find('.', prefix.size()) - prefix.size());
        // drumul inapoi respinge orice alta forma (zerouri in fata, .corrupt.<ts>, .tmp)
        if (!fsutil::parse_u64(digits, &file.number) || file.path() != name) return std::nullopt;
        return file;
    }
};

// live: baza cea mai noua, apoi segmentele de dupa ea, in ordinea redarii. stale: ce a
// inlocuit baza si un crash a lasat pe disc. false = directorul nu poate fi citit sau
// lipseste un segment din sir (*error spune care).
inline bool list_aof(std::vector<AofFile>* live, std::vector<AofFile>* stale, std::string* error) {
    live->clear();
    stale->clear();
    std::vector<AofFile> all;
    std::error_code ec;
    for (std::filesystem::directory_iterator it(".", ec), end; !ec && it != end; it.increment(ec)) {
        if (const auto file = AofFile::parse(it->path().filename().string())) all.push_back(*file);
    }
    if (ec) {
        *error = "directorul de date nu poate fi citit: " + ec.message();
        return false;
    }
    // baza n vine dupa segmentul n, pe care il contine
    std::ranges::sort(all, {}, [](const AofFile& f) { return std::pair(f.number, f.base); });
    const auto newest_base = std::find_if(all.rbegin(), all.rend(), [](const AofFile& f) { return f.base; });
    const auto first = newest_base == all.rend() ? all.begin() : newest_base.base() - 1;
    stale->assign(all.begin(), first);
    live->assign(first, all.end());
    if (live->empty()) return true;

    // baza aparea doar dupa ce segmentul urmator exista; fara baza, sirul incepe oriunde
    // (PER-10: segmentele acoperite de snapshot-uri se sterg)
    uint64_t expected = live->front().number + live->front().base;
    for (size_t i = live->front().base; i < live->size(); ++i) {
        if ((*live)[i].number != expected) break;
        ++expected;
    }
    if (live->back().base || expected != live->back().number + 1) {
        *error = "lipseste " + AofFile{expected}.path();
        return false;
    }
    return true;
}
