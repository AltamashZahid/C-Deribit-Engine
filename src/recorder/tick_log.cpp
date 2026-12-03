#include "recorder/tick_log.hpp"

#include <algorithm>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <format>
#include <stdexcept>

#include "recorder/crc32.hpp"

namespace de::rec {

namespace fs = std::filesystem;

namespace {

constexpr std::int64_t kNsPerDay = 86'400'000'000'000;

int seek64(std::FILE* f, std::uint64_t offset) {
#ifdef _WIN32
    return _fseeki64(f, static_cast<long long>(offset), SEEK_SET);
#else
    return fseeko(f, static_cast<off_t>(offset), SEEK_SET);
#endif
}

std::uint64_t tell64(std::FILE* f) {
#ifdef _WIN32
    return static_cast<std::uint64_t>(_ftelli64(f));
#else
    return static_cast<std::uint64_t>(ftello(f));
#endif
}

std::int64_t floor_div(std::int64_t a, std::int64_t b) { return a / b - ((a % b != 0) && ((a < 0) != (b < 0))); }

std::string file_name(std::int64_t wall_ns, std::uint64_t n) {
    const std::time_t secs = static_cast<std::time_t>(floor_div(wall_ns, 1'000'000'000));
    std::tm tm{};
#ifdef _WIN32
    gmtime_s(&tm, &secs);
#else
    gmtime_r(&secs, &tm);
#endif
    return std::format("ticks-{:04}{:02}{:02}-{:02}{:02}{:02}-{:03}.bin", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
                       tm.tm_hour, tm.tm_min, tm.tm_sec, n % 1000);
}

}  // namespace

std::string_view to_string(MsgType type) noexcept {
    switch (type) {
        case MsgType::InstrumentDef: return "instrument";
        case MsgType::BookSnapshot: return "snapshot";
        case MsgType::BookChange: return "change";
        case MsgType::Trade: return "trade";
        case MsgType::Other: return "other";
    }
    return "unknown";
}

std::uint32_t record_crc(RecordHeader header, std::span<const std::byte> payload) noexcept {
    header.crc = 0;
    const auto c = crc32(&header, sizeof header);
    return crc32(payload.data(), payload.size(), c);
}

// ---- Writer -------------------------------------------------------------------------------

TickLogWriter::TickLogWriter(WriterOptions options) : opts_(std::move(options)) {
    if (opts_.dir.empty()) throw std::runtime_error("tick log directory is empty");
    fs::create_directories(opts_.dir);
}

TickLogWriter::~TickLogWriter() { close(); }

void TickLogWriter::put(const void* data, std::size_t n) {
    if (n && std::fwrite(data, 1, n, file_) != n) throw std::runtime_error("write failed: " + path_);
    file_bytes_ += n;
    bytes_written_ += n;
}

void TickLogWriter::open_new(std::int64_t wall_ns) {
    close();
    path_ = (fs::path(opts_.dir) / file_name(wall_ns, files_opened_)).string();
    file_ = std::fopen(path_.c_str(), "wb");
    if (!file_) throw std::runtime_error("cannot create " + path_);
    std::setvbuf(file_, nullptr, _IOFBF, 1 << 20);
    index_ = std::fopen((path_ + ".idx").c_str(), "wb");  // optional: replay works without it
    ++files_opened_;
    file_bytes_ = 0;
    file_day_ = floor_div(wall_ns, kNsPerDay);
    next_index_ns_ = 0;

    FileHeader fh;
    fh.created_wall_ns = wall_ns;
    put(&fh, sizeof fh);
    // Repeat the instrument dictionary so this file can be read without the earlier ones.
    for (const auto& [id, name] : instruments_) {
        RecordHeader h;
        h.type = static_cast<std::uint16_t>(MsgType::InstrumentDef);
        h.flags = kFlagRepeat;
        h.instrument_id = id;
        h.wall_ns = wall_ns;
        h.payload_len = static_cast<std::uint32_t>(name.size());
        const std::span payload(reinterpret_cast<const std::byte*>(name.data()), name.size());
        h.crc = record_crc(h, payload);
        put(&h, sizeof h);
        put(name.data(), name.size());
    }
}

void TickLogWriter::write(RecordHeader h, std::span<const std::byte> payload) {
    h.sync = kRecordSync;
    h.payload_len = static_cast<std::uint32_t>(payload.size());
    const std::uint64_t size = sizeof h + payload.size();
    const std::uint64_t base = sizeof(FileHeader);
    const bool has_records = file_ && file_bytes_ > base;
    if (!file_ || (opts_.rotate_daily && floor_div(h.wall_ns, kNsPerDay) != file_day_) ||
        (has_records && file_bytes_ + size > opts_.max_file_bytes))
        open_new(h.wall_ns);

    if (index_ && h.wall_ns >= next_index_ns_) {
        const IndexEntry e{h.wall_ns, h.exch_ts_ms, file_bytes_, h.seq};
        std::fwrite(&e, sizeof e, 1, index_);
        next_index_ns_ = (floor_div(h.wall_ns, opts_.index_interval_ns) + 1) * opts_.index_interval_ns;
    }
    h.crc = record_crc(h, payload);
    put(&h, sizeof h);
    put(payload.data(), payload.size());

    if (static_cast<MsgType>(h.type) == MsgType::InstrumentDef && !(h.flags & kFlagRepeat))
        instruments_[h.instrument_id].assign(reinterpret_cast<const char*>(payload.data()), payload.size());
}

void TickLogWriter::flush() {
    if (file_) std::fflush(file_);
    if (index_) std::fflush(index_);
}

void TickLogWriter::close() {
    if (file_) std::fclose(file_);
    if (index_) std::fclose(index_);
    file_ = nullptr;
    index_ = nullptr;
}

// ---- Reader -------------------------------------------------------------------------------

TickLogReader::TickLogReader(const std::string& path) : path_(path) {
    file_ = std::fopen(path.c_str(), "rb");
    if (!file_) throw std::runtime_error("cannot open " + path);
    std::setvbuf(file_, nullptr, _IOFBF, 1 << 20);
    if (std::fread(&header_, sizeof header_, 1, file_) != 1 || std::memcmp(header_.magic, "DETICK", 6) != 0 ||
        header_.record_header_size != sizeof(RecordHeader)) {
        std::fclose(file_);
        file_ = nullptr;
        throw std::runtime_error("not a tick log (bad file header): " + path);
    }
}

TickLogReader::~TickLogReader() {
    if (file_) std::fclose(file_);
}

bool TickLogReader::resync(std::uint64_t from) {
    std::clearerr(file_);
    seek64(file_, from);
    // Byte-wise scan for the sync marker; only runs after damage, so simplicity wins.
    std::uint32_t window = 0;
    std::uint64_t pos = from;
    int filled = 0;
    for (int c; (c = std::fgetc(file_)) != EOF; ++pos) {
        window = (window >> 8) | (static_cast<std::uint32_t>(c) << 24);
        if (++filled >= 4 && window == kRecordSync) {
            seek64(file_, pos - 3);
            return true;
        }
    }
    return false;  // no further record: positioned at the end
}

ReadStatus TickLogReader::next(Record& out) {
    const std::uint64_t start = tell64(file_);
    const std::size_t got = std::fread(&out.header, 1, sizeof out.header, file_);
    if (got == 0) return ReadStatus::End;
    if (got < sizeof out.header) return ReadStatus::Truncated;
    const auto& h = out.header;
    if (h.sync != kRecordSync || h.payload_len > kMaxPayload) {
        ++corrupt_;
        resync(start + 1);
        return ReadStatus::Corrupt;
    }
    out.payload.resize(h.payload_len);
    if (h.payload_len && std::fread(out.payload.data(), 1, h.payload_len, file_) != h.payload_len) {
        // Either the writer died mid-record (nothing follows), or a damaged length points
        // past the end (more records follow).
        if (!resync(start + 1)) return ReadStatus::Truncated;
        ++corrupt_;
        return ReadStatus::Corrupt;
    }
    if (record_crc(h, out.payload) != h.crc) {
        ++corrupt_;
        resync(start + 1);
        return ReadStatus::Corrupt;
    }
    if (out.type() == MsgType::InstrumentDef) instruments_[h.instrument_id] = std::string(out.text());
    return ReadStatus::Ok;
}

bool TickLogReader::seek_wall(std::int64_t wall_ns) {
    std::FILE* idx = std::fopen((path_ + ".idx").c_str(), "rb");
    if (!idx) return false;
    std::uint64_t target = sizeof(FileHeader);
    for (IndexEntry e; std::fread(&e, sizeof e, 1, idx) == 1;) {
        if (e.wall_ns > wall_ns) break;
        target = e.offset;
    }
    std::fclose(idx);
    // Read the instrument dictionary at the start of the file before jumping.
    seek64(file_, sizeof(FileHeader));
    Record r;
    while (tell64(file_) < target && next(r) == ReadStatus::Ok && r.type() == MsgType::InstrumentDef) {
    }
    seek64(file_, target);
    return true;
}

std::vector<std::string> list_log_files(const std::string& path) {
    std::vector<std::string> out;
    if (fs::is_regular_file(path)) {
        out.push_back(path);
        return out;
    }
    if (!fs::is_directory(path)) throw std::runtime_error("no such file or directory: " + path);
    for (const auto& e : fs::directory_iterator(path)) {
        const auto name = e.path().filename().string();
        if (e.is_regular_file() && name.starts_with("ticks-") && name.ends_with(".bin")) out.push_back(e.path().string());
    }
    std::sort(out.begin(), out.end());
    if (out.empty()) throw std::runtime_error("no ticks-*.bin files in " + path);
    return out;
}

}  // namespace de::rec
