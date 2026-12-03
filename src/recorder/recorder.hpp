#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>

#include "recorder/spsc_byte_ring.hpp"
#include "recorder/tick_log.hpp"

namespace de::rec {

struct RecorderOptions {
    std::string dir;
    std::size_t ring_bytes = 64u << 20;          // power of two
    std::uint64_t max_file_bytes = 1ull << 30;
    bool rotate_daily = true;
    int flush_interval_ms = 200;                 // fflush cadence while idle-polling
    int idle_sleep_us = 500;                     // recorder thread sleep when the ring is empty
};

struct RecorderStats {
    std::atomic<std::uint64_t> offered{0};   // records record() was asked to store
    std::atomic<std::uint64_t> dropped{0};   // ring full: not stored (leaves a seq gap)
    std::atomic<std::uint64_t> written{0};   // records written to disk
    std::atomic<std::uint64_t> bytes{0};     // bytes written to disk, headers included
    std::atomic<std::uint64_t> files{0};
    std::atomic<std::uint64_t> write_errors{0};
};

// Records market-data frames to a tick log (see tick_log.hpp) without slowing the thread
// that receives them.
//
// record() is called on the Deribit I/O thread, the ring's single producer. It copies the
// header and the raw frame into a preallocated SpscByteRing: no allocation (except once
// per new instrument name), no lock, no system call. If the ring is full the record is
// dropped and counted rather than blocking the market-data path. A dedicated thread drains
// the ring, computes CRCs and writes the files.
class Recorder {
public:
    explicit Recorder(RecorderOptions options);
    ~Recorder();
    Recorder(const Recorder&) = delete;
    Recorder& operator=(const Recorder&) = delete;

    void start();
    // Writes everything already in the ring, then joins the thread and closes the file.
    void stop();

    // ---- producer: one thread only ----------------------------------------------------------
    // Returns false if the record was dropped (ring full or payload too large).
    bool record(MsgType type, std::string_view instrument, std::int64_t exch_ts_ms, std::int64_t recv_ns,
                std::string_view payload);

    // ---- any thread -----------------------------------------------------------------------
    const RecorderStats& stats() const noexcept { return stats_; }
    std::string current_file() const;
    const std::string& dir() const noexcept { return opts_.dir; }
    std::size_t ring_used() const noexcept { return ring_.used(); }

private:
    bool push(MsgType type, std::uint32_t instrument_id, std::int64_t exch_ts_ms, std::int64_t recv_ns,
              std::string_view payload);
    std::uint32_t instrument_id(std::string_view name, std::int64_t recv_ns);
    void run();

    struct StringHash {
        using is_transparent = void;
        std::size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
    };

    RecorderOptions opts_;
    SpscByteRing ring_;
    RecorderStats stats_;
    // Producer-only state.
    std::unordered_map<std::string, std::uint32_t, StringHash, std::equal_to<>> ids_;
    std::uint64_t next_seq_ = 1;
    // Recorder thread.
    std::thread thread_;
    std::atomic<bool> stopping_{false};
    mutable std::mutex file_mu_;  // guards current_file_ (read by the CLI)
    std::string current_file_;
};

}  // namespace de::rec
