// ticktool: inspect and verify tick logs written by `deribit_engine --record`.
//
//   ticktool info   PATH        per-file summary: records by type, instruments, time span
//   ticktool verify PATH        exit 1 if any record is corrupt, truncated or missing
//   ticktool dump   PATH [N]    print the first N records (default 20)

#include <cstdio>
#include <cstdlib>
#include <exception>
#include <map>
#include <string>

#include "recorder/tick_log.hpp"

using namespace de::rec;

namespace {

struct Totals {
    std::uint64_t records = 0, corrupt = 0, truncated = 0, missing = 0, bytes = 0;
    std::map<MsgType, std::uint64_t> by_type;
};

int usage() {
    std::puts("usage: ticktool info|verify PATH\n       ticktool dump PATH [N]");
    return 2;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) return usage();
    const std::string cmd = argv[1], path = argv[2];
    const long limit = argc > 3 ? std::strtol(argv[3], nullptr, 10) : 20;
    if (cmd != "info" && cmd != "verify" && cmd != "dump") return usage();
    try {
        Totals t;
        std::uint64_t last_seq = 0;
        long dumped = 0;
        for (const auto& file : list_log_files(path)) {
            TickLogReader reader(file);
            Totals f;
            std::int64_t first_wall = 0, last_wall = 0;
            Record r;
            for (bool more = true; more;) {
                switch (reader.next(r)) {
                    case ReadStatus::End: more = false; break;
                    case ReadStatus::Truncated: ++f.truncated; more = false; break;
                    case ReadStatus::Corrupt: ++f.corrupt; break;
                    case ReadStatus::Ok: {
                        const auto& h = r.header;
                        ++f.records;
                        ++f.by_type[r.type()];
                        f.bytes += sizeof h + h.payload_len;
                        if (!(h.flags & kFlagRepeat)) {
                            if (last_seq && h.seq > last_seq + 1) f.missing += h.seq - last_seq - 1;
                            last_seq = h.seq;
                        }
                        if (h.wall_ns) {
                            if (!first_wall) first_wall = h.wall_ns;
                            last_wall = h.wall_ns;
                        }
                        if (cmd == "dump" && dumped < limit) {
                            ++dumped;
                            const auto it = reader.instruments().find(h.instrument_id);
                            const std::string inst = it == reader.instruments().end() ? "?" : it->second;
                            const auto text = r.text();
                            std::printf("seq=%llu %-10s %-24s exch_ts=%lld recv_ns=%lld len=%u  %.*s\n",
                                        static_cast<unsigned long long>(h.seq), std::string(to_string(r.type())).c_str(),
                                        inst.c_str(), static_cast<long long>(h.exch_ts_ms),
                                        static_cast<long long>(h.recv_ns), h.payload_len,
                                        static_cast<int>(text.size() < 100 ? text.size() : 100), text.data());
                        }
                        break;
                    }
                }
            }
            if (cmd == "info") {
                std::printf("%s\n  records=%llu bytes=%llu span=%.1fs corrupt=%llu truncated=%llu missing=%llu\n  ",
                            file.c_str(), static_cast<unsigned long long>(f.records),
                            static_cast<unsigned long long>(f.bytes), static_cast<double>(last_wall - first_wall) / 1e9,
                            static_cast<unsigned long long>(f.corrupt), static_cast<unsigned long long>(f.truncated),
                            static_cast<unsigned long long>(f.missing));
                for (const auto& [type, n] : f.by_type)
                    std::printf("%s=%llu ", std::string(to_string(type)).c_str(), static_cast<unsigned long long>(n));
                std::printf("\n  instruments:");
                for (const auto& [id, name] : reader.instruments()) std::printf(" %u=%s", id, name.c_str());
                std::printf("\n");
            }
            t.records += f.records;
            t.corrupt += f.corrupt;
            t.truncated += f.truncated;
            t.missing += f.missing;
            t.bytes += f.bytes;
        }
        std::printf("total: records=%llu bytes=%llu corrupt=%llu truncated=%llu missing=%llu\n",
                    static_cast<unsigned long long>(t.records), static_cast<unsigned long long>(t.bytes),
                    static_cast<unsigned long long>(t.corrupt), static_cast<unsigned long long>(t.truncated),
                    static_cast<unsigned long long>(t.missing));
        if (cmd == "verify") {
            const bool ok = t.corrupt == 0 && t.truncated == 0 && t.missing == 0;
            std::puts(ok ? "OK" : "PROBLEMS FOUND");
            return ok ? 0 : 1;
        }
        return 0;
    } catch (const std::exception& e) {
        std::fprintf(stderr, "ticktool: %s\n", e.what());
        return 2;
    }
}
