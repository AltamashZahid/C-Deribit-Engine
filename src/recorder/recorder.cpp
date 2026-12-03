#include "recorder/recorder.hpp"

#include <chrono>
#include <cstring>
#include <exception>
#include <utility>

#include "common/logger.hpp"
#include "common/time.hpp"

namespace de::rec {

Recorder::Recorder(RecorderOptions options) : opts_(std::move(options)), ring_(opts_.ring_bytes) {}

Recorder::~Recorder() { stop(); }

void Recorder::start() {
    if (thread_.joinable()) return;
    stopping_ = false;
    thread_ = std::thread([this] { run(); });
}

void Recorder::stop() {
    stopping_ = true;
    if (thread_.joinable()) thread_.join();
}

std::string Recorder::current_file() const {
    std::lock_guard lock(file_mu_);
    return current_file_;
}

std::uint32_t Recorder::instrument_id(std::string_view name, std::int64_t recv_ns) {
    if (auto it = ids_.find(name); it != ids_.end()) return it->second;
    // First time this instrument is seen: the one allocation on this path.
    const auto id = static_cast<std::uint32_t>(ids_.size() + 1);
    ids_.emplace(std::string(name), id);
    push(MsgType::InstrumentDef, id, 0, recv_ns, name);
    return id;
}

bool Recorder::record(MsgType type, std::string_view instrument, std::int64_t exch_ts_ms, std::int64_t recv_ns,
                      std::string_view payload) {
    const auto id = instrument_id(instrument, recv_ns);
    return push(type, id, exch_ts_ms, recv_ns, payload);
}

bool Recorder::push(MsgType type, std::uint32_t instrument_id, std::int64_t exch_ts_ms, std::int64_t recv_ns,
                    std::string_view payload) {
    stats_.offered.fetch_add(1, std::memory_order_relaxed);
    RecordHeader h;
    h.type = static_cast<std::uint16_t>(type);
    h.instrument_id = instrument_id;
    h.seq = next_seq_++;  // assigned even if dropped, so the reader can see the gap
    h.exch_ts_ms = exch_ts_ms;
    h.recv_ns = recv_ns;
    h.wall_ns = wall_ns();
    h.payload_len = static_cast<std::uint32_t>(payload.size());
    std::byte* p = ring_.begin_write(sizeof h + payload.size());
    if (!p) {
        stats_.dropped.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    std::memcpy(p, &h, sizeof h);
    std::memcpy(p + sizeof h, payload.data(), payload.size());
    ring_.commit_write();
    return true;
}

void Recorder::run() {
    WriterOptions wo;
    wo.dir = opts_.dir;
    wo.max_file_bytes = opts_.max_file_bytes;
    wo.rotate_daily = opts_.rotate_daily;
    std::unique_ptr<TickLogWriter> writer;
    try {
        writer = std::make_unique<TickLogWriter>(wo);
    } catch (const std::exception& e) {
        LOG_ERROR("recorder: {}; recording disabled", e.what());
        stats_.write_errors.fetch_add(1, std::memory_order_relaxed);
    }
    auto last_flush = std::chrono::steady_clock::now();
    std::uint64_t files_seen = 0;
    for (;;) {
        const auto rec = ring_.begin_read();
        if (rec.empty()) {
            if (stopping_.load(std::memory_order_acquire) && ring_.used() == 0) break;
            const auto now = std::chrono::steady_clock::now();
            if (writer && now - last_flush >= std::chrono::milliseconds(opts_.flush_interval_ms)) {
                writer->flush();
                last_flush = now;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(opts_.idle_sleep_us));
            continue;
        }
        if (writer) {
            RecordHeader h;
            std::memcpy(&h, rec.data(), sizeof h);
            try {
                writer->write(h, rec.subspan(sizeof h));
                stats_.written.fetch_add(1, std::memory_order_relaxed);
                stats_.bytes.store(writer->bytes_written(), std::memory_order_relaxed);
                if (writer->files_opened() != files_seen) {
                    files_seen = writer->files_opened();
                    stats_.files.store(files_seen, std::memory_order_relaxed);
                    std::lock_guard lock(file_mu_);
                    current_file_ = writer->current_file();
                    LOG_INFO("recorder: writing {}", current_file_);
                }
            } catch (const std::exception& e) {
                if (stats_.write_errors.fetch_add(1, std::memory_order_relaxed) == 0) LOG_ERROR("recorder: {}", e.what());
            }
        }
        ring_.commit_read();  // consumed even when not written, so the producer never stalls
    }
    if (writer) writer->close();
}

}  // namespace de::rec
