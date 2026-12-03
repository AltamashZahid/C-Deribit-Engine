#include "recorder/replayer.hpp"

#include <chrono>
#include <exception>
#include <thread>
#include <utility>

#include <boost/json.hpp>

#include "common/logger.hpp"
#include "common/time.hpp"
#include "deribit/book_feed.hpp"
#include "recorder/tick_log.hpp"

namespace de::rec {

namespace json = boost::json;

namespace {
constexpr std::size_t kArenaBytes = 1 << 20;  // same budget as the live client
}

Replayer::Replayer(ReplayOptions options, BookHandler on_book, NotificationHandler on_notification)
    : opts_(std::move(options)),
      on_book_(std::move(on_book)),
      on_notification_(std::move(on_notification)),
      arena_(new unsigned char[kArenaBytes]) {}

Replayer::~Replayer() = default;

void Replayer::dispatch(std::string_view frame, ReplayResult& r) {
    json::monotonic_resource mr(arena_.get(), kArenaBytes);
    boost::system::error_code ec;
    json::value v = json::parse(frame, ec, &mr);
    if (ec || !v.is_object()) return;
    const auto* params = v.get_object().if_contains("params");
    if (!params || !params->is_object()) return;
    const auto* ch = params->get_object().if_contains("channel");
    const auto* data = params->get_object().if_contains("data");
    if (!ch || !ch->is_string() || !data) return;
    const std::string_view channel = ch->get_string();

    if (!channel.starts_with("book.")) {
        ++r.notifications;
        if (on_notification_) on_notification_(channel, *data, now_ns());
        return;
    }
    const auto inst = deribit::instrument_of_channel(channel);
    auto it = books_.find(inst);
    if (it == books_.end()) it = books_.emplace(std::string(inst), OrderBook(std::string(inst))).first;
    OrderBook& book = it->second;
    deribit::BookApply result;
    try {
        result = data->is_object() ? deribit::apply_book_message(book, data->get_object()) : deribit::BookApply::Invalid;
    } catch (const std::exception&) {
        book.invalidate();
        result = deribit::BookApply::Invalid;
    }
    switch (result) {
        case deribit::BookApply::Snapshot:
            ++r.snapshots;
            [[fallthrough]];
        case deribit::BookApply::Applied:
            ++r.book_updates;
            if (on_book_) on_book_(book, now_ns());
            break;
        case deribit::BookApply::Gap:
        case deribit::BookApply::Invalid:
            ++r.book_gaps;
            break;
    }
}

ReplayResult Replayer::run(const std::atomic<bool>* stop) {
    const auto files = list_log_files(opts_.path);
    ReplayResult r;
    const std::int64_t started = now_ns();

    // With a start time, begin at the last file created at or before it.
    std::size_t first = 0;
    if (opts_.from_wall_ns > 0) {
        for (std::size_t i = 0; i < files.size(); ++i) {
            try {
                if (TickLogReader(files[i]).file_header().created_wall_ns <= opts_.from_wall_ns) first = i;
            } catch (const std::exception&) {
            }
        }
    }

    std::uint64_t last_seq = 0;
    std::int64_t t0 = 0, w0 = 0, prev_recv = 0;  // pacing
    Record rec;
    for (std::size_t i = first; i < files.size(); ++i) {
        std::unique_ptr<TickLogReader> reader;
        try {
            reader = std::make_unique<TickLogReader>(files[i]);
        } catch (const std::exception& e) {
            LOG_WARN("replay: skipping {}", e.what());
            ++r.corrupt;
            continue;
        }
        ++r.files;
        if (i == first && opts_.from_wall_ns > 0) reader->seek_wall(opts_.from_wall_ns);
        for (;;) {
            if (stop && stop->load(std::memory_order_relaxed)) {
                r.elapsed_ns = now_ns() - started;
                return r;
            }
            const auto status = reader->next(rec);
            if (status == ReadStatus::End) break;
            if (status == ReadStatus::Truncated) {
                ++r.truncated;
                break;
            }
            if (status == ReadStatus::Corrupt) {
                ++r.corrupt;
                continue;
            }
            const auto& h = rec.header;
            if (!(h.flags & kFlagRepeat)) {
                if (h.seq > last_seq + 1 && last_seq != 0) r.missing += h.seq - last_seq - 1;
                last_seq = h.seq;  // a smaller seq means a new recording session: no gap
            }
            ++r.records;
            if (rec.type() == MsgType::InstrumentDef) continue;
            if (h.wall_ns < opts_.from_wall_ns) continue;

            if (opts_.speed > 0 && h.recv_ns > 0) {
                if (t0 == 0 || h.recv_ns < prev_recv) {  // first record, or a new session's clock
                    t0 = h.recv_ns;
                    w0 = now_ns();
                }
                prev_recv = h.recv_ns;
                const auto due = w0 + static_cast<std::int64_t>(static_cast<double>(h.recv_ns - t0) / opts_.speed);
                for (std::int64_t now; (now = now_ns()) < due;) {
                    if (due - now > 2'000'000) std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    else std::this_thread::yield();
                }
            }
            if (h.exch_ts_ms) {
                if (!r.first_exch_ms) r.first_exch_ms = h.exch_ts_ms;
                r.last_exch_ms = h.exch_ts_ms;
            }
            dispatch(rec.text(), r);
        }
    }
    r.elapsed_ns = now_ns() - started;
    return r;
}

}  // namespace de::rec
