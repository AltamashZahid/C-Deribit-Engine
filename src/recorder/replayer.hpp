#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <boost/json/value.hpp>

#include "deribit/order_book.hpp"

namespace de::rec {

struct ReplayOptions {
    std::string path;               // a ticks-*.bin file or a directory of them
    double speed = 0;               // 0 = as fast as possible; 1 = original timing; 10 = ten times faster
    std::int64_t from_wall_ns = 0;  // skip records recorded before this wall-clock time (0 = from the start)
};

struct ReplayResult {
    std::uint64_t files = 0;
    std::uint64_t records = 0;        // valid records read (instrument definitions included)
    std::uint64_t book_updates = 0;   // snapshots + changes applied to a book
    std::uint64_t snapshots = 0;
    std::uint64_t book_gaps = 0;      // changes that didn't apply in sequence (book invalid until the next snapshot)
    std::uint64_t notifications = 0;  // trades and other non-book frames
    std::uint64_t corrupt = 0;        // records skipped because of a bad sync marker, length or CRC
    std::uint64_t truncated = 0;      // files that end mid-record
    std::uint64_t missing = 0;        // records the recorder dropped (gaps in the sequence numbers)
    std::int64_t elapsed_ns = 0;
    std::int64_t first_exch_ms = 0, last_exch_ms = 0;
};

// Feeds a recorded tick log back through the market-data pipeline: each frame is parsed
// into a preallocated arena exactly as the live client parses it, book frames go through
// the same apply_book_message() into OrderBooks, and the same handlers are called. Replay
// has no exchange to resubscribe to, so after a gap a book stays invalid until the next
// snapshot in the log.
//
// run() works on the calling thread. Handlers get now_ns() at dispatch as recv_ns, so
// downstream latency measurements measure the replay, not the original session.
class Replayer {
public:
    using BookHandler = std::function<void(const OrderBook& book, std::int64_t recv_ns)>;
    using NotificationHandler =
        std::function<void(std::string_view channel, const boost::json::value& data, std::int64_t recv_ns)>;

    Replayer(ReplayOptions options, BookHandler on_book, NotificationHandler on_notification = {});
    ~Replayer();
    Replayer(const Replayer&) = delete;
    Replayer& operator=(const Replayer&) = delete;

    // Throws std::runtime_error if the path has no tick log files.
    ReplayResult run(const std::atomic<bool>* stop = nullptr);

    // Books after the replay, by instrument name.
    const std::map<std::string, OrderBook, std::less<>>& books() const noexcept { return books_; }

private:
    void dispatch(std::string_view frame, ReplayResult& r);

    ReplayOptions opts_;
    BookHandler on_book_;
    NotificationHandler on_notification_;
    std::unique_ptr<unsigned char[]> arena_;
    std::map<std::string, OrderBook, std::less<>> books_;
};

}  // namespace de::rec
