#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <map>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace de::rec {

// ---- On-disk format -----------------------------------------------------------------------
//
// A tick log is a directory of append-only files named ticks-YYYYMMDD-HHMMSS-NNN.bin. Each
// file is a FileHeader followed by records:
//
//   [RecordHeader: 56 bytes][payload: payload_len bytes][RecordHeader]...
//
// The payload of market-data records is the raw Deribit JSON-RPC frame exactly as it was
// received, so replay runs it through the same parser and book code as the live client.
// Each file starts by repeating the InstrumentDef records (id -> name) seen so far, so any
// single file can be read on its own. All integers are little-endian.
//
// A sidecar <file>.idx holds one IndexEntry per second of wall time (offset of the first
// record at or after that second), used to jump into a file by time.

enum class MsgType : std::uint16_t {
    InstrumentDef = 1,  // payload: instrument name; defines header.instrument_id
    BookSnapshot = 2,   // book.* frame with type "snapshot"
    BookChange = 3,     // book.* frame with type "change"
    Trade = 4,          // trades.* frame
    Other = 15,
};
std::string_view to_string(MsgType type) noexcept;

inline constexpr std::uint32_t kRecordSync = 0x4B434954u;  // "TICK" in little-endian byte order
inline constexpr std::uint16_t kFlagRepeat = 1;           // InstrumentDef repeated at the start of a rotated file
inline constexpr std::size_t kMaxPayload = 16u << 20;

struct RecordHeader {
    std::uint32_t sync = kRecordSync;
    std::uint32_t crc = 0;          // CRC-32 of this header (with crc = 0) followed by the payload
    std::uint32_t payload_len = 0;
    std::uint32_t instrument_id = 0;
    std::uint16_t type = 0;         // MsgType
    std::uint16_t flags = 0;
    std::uint32_t reserved = 0;
    std::uint64_t seq = 0;          // +1 for every record offered in a session; a dropped record leaves a gap
    std::int64_t exch_ts_ms = 0;    // Deribit's timestamp, 0 if the message has none
    std::int64_t recv_ns = 0;       // local steady clock when the frame was read off the socket
    std::int64_t wall_ns = 0;       // local wall clock, ns since the Unix epoch
};
static_assert(sizeof(RecordHeader) == 56, "the record header is part of the file format");
static_assert(std::endian::native == std::endian::little, "the tick log is written in native little-endian order");

struct FileHeader {
    char magic[8] = {'D', 'E', 'T', 'I', 'C', 'K', '0', '1'};
    std::uint32_t version = 1;
    std::uint32_t record_header_size = sizeof(RecordHeader);
    std::int64_t created_wall_ns = 0;
    std::int64_t reserved = 0;
};
static_assert(sizeof(FileHeader) == 32, "the file header is part of the file format");

struct IndexEntry {
    std::int64_t wall_ns = 0;
    std::int64_t exch_ts_ms = 0;
    std::uint64_t offset = 0;  // byte offset of the record in the .bin file
    std::uint64_t seq = 0;
};
static_assert(sizeof(IndexEntry) == 32, "the index entry is part of the file format");

// CRC of a record: the header with crc = 0, then the payload.
std::uint32_t record_crc(RecordHeader header, std::span<const std::byte> payload) noexcept;

// ---- Writer ----------------------------------------------------------------------------------

struct WriterOptions {
    std::string dir;
    std::uint64_t max_file_bytes = 1ull << 30;  // rotate before a file would exceed this
    bool rotate_daily = true;                   // rotate when the UTC date of wall_ns changes
    std::int64_t index_interval_ns = 1'000'000'000;
};

// Appends records to the current file, rotating by size and by UTC day. Not thread-safe:
// the recorder thread is its only user. Throws std::runtime_error when a file can't be
// created or written.
class TickLogWriter {
public:
    explicit TickLogWriter(WriterOptions options);
    ~TickLogWriter();
    TickLogWriter(const TickLogWriter&) = delete;
    TickLogWriter& operator=(const TickLogWriter&) = delete;

    // Computes header.crc and appends the record (opening or rotating the file first if needed).
    void write(RecordHeader header, std::span<const std::byte> payload);
    void flush();
    void close();

    const std::string& current_file() const noexcept { return path_; }
    std::uint64_t files_opened() const noexcept { return files_opened_; }
    std::uint64_t bytes_written() const noexcept { return bytes_written_; }

private:
    void open_new(std::int64_t wall_ns);
    void put(const void* data, std::size_t n);

    WriterOptions opts_;
    std::FILE* file_ = nullptr;
    std::FILE* index_ = nullptr;
    std::string path_;
    std::map<std::uint32_t, std::string> instruments_;
    std::uint64_t file_bytes_ = 0;
    std::int64_t file_day_ = -1;
    std::int64_t next_index_ns_ = 0;
    std::uint64_t files_opened_ = 0;
    std::uint64_t bytes_written_ = 0;
};

// ---- Reader ----------------------------------------------------------------------------------

struct Record {
    RecordHeader header;
    std::vector<std::byte> payload;
    MsgType type() const noexcept { return static_cast<MsgType>(header.type); }
    std::string_view text() const noexcept {
        return {reinterpret_cast<const char*>(payload.data()), payload.size()};
    }
};

enum class ReadStatus {
    Ok,         // `out` holds the next record
    End,        // clean end of file
    Corrupt,    // a damaged record was skipped; call next() again to continue after it
    Truncated,  // the file ends in the middle of a record (e.g. the writer was killed)
};

// Sequential reader for one file. Validates every record's sync marker, length and CRC.
// After a damaged record it scans forward to the next sync marker, so one bad record
// costs only itself.
class TickLogReader {
public:
    // Throws std::runtime_error if the file can't be opened or has no valid file header.
    explicit TickLogReader(const std::string& path);
    ~TickLogReader();
    TickLogReader(const TickLogReader&) = delete;
    TickLogReader& operator=(const TickLogReader&) = delete;

    ReadStatus next(Record& out);
    // Positions at the latest index entry at or before `wall_ns` (or the first record if
    // there is none). Returns false if the file has no .idx sidecar.
    bool seek_wall(std::int64_t wall_ns);

    const FileHeader& file_header() const noexcept { return header_; }
    // id -> name, from the InstrumentDef records read so far.
    const std::map<std::uint32_t, std::string>& instruments() const noexcept { return instruments_; }
    std::uint64_t corrupt() const noexcept { return corrupt_; }
    const std::string& path() const noexcept { return path_; }

private:
    // Scans from `from` to the next sync marker; false (and at EOF) if there is none.
    bool resync(std::uint64_t from);

    std::string path_;
    std::FILE* file_ = nullptr;
    FileHeader header_;
    std::map<std::uint32_t, std::string> instruments_;
    std::uint64_t corrupt_ = 0;
};

// `path` itself if it is a file, else the ticks-*.bin files in that directory in name
// (= time) order. Throws std::runtime_error if nothing is found.
std::vector<std::string> list_log_files(const std::string& path);

}  // namespace de::rec
