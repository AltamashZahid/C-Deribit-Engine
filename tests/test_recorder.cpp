// Tick recorder and replay: CRC, the SPSC byte ring, the file format (rotation, corruption,
// truncation, index), the recorder's drop accounting, and record -> replay through a real
// Client against the fake TLS Deribit server, checking that replay rebuilds identical books.

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <boost/json.hpp>

#include "common/time.hpp"
#include "deribit/client.hpp"
#include "fake_deribit.hpp"
#include "recorder/crc32.hpp"
#include "recorder/recorder.hpp"
#include "recorder/replayer.hpp"
#include "recorder/spsc_byte_ring.hpp"
#include "recorder/tick_log.hpp"
#include "test.hpp"

using namespace de;
using namespace de::rec;
using namespace fake;
namespace json = boost::json;
namespace fs = std::filesystem;

namespace {

// A fresh temporary directory, removed when the test ends.
struct TempDir {
    fs::path path;
    TempDir() {
        path = fs::temp_directory_path() /
               ("de_rec_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        fs::create_directories(path);
    }
    ~TempDir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
    std::string str() const { return path.string(); }
};

std::span<const std::byte> bytes(std::string_view s) { return {reinterpret_cast<const std::byte*>(s.data()), s.size()}; }

RecordHeader header(MsgType type, std::uint64_t seq, std::int64_t wall_ns, std::uint32_t id = 1) {
    RecordHeader h;
    h.type = static_cast<std::uint16_t>(type);
    h.seq = seq;
    h.wall_ns = wall_ns;
    h.recv_ns = wall_ns;
    h.instrument_id = id;
    return h;
}

std::string frame(const std::string& channel, const json::value& data) {
    return json::serialize(json::object{
        {"jsonrpc", "2.0"}, {"method", "subscription"}, {"params", {{"channel", channel}, {"data", data}}}});
}

json::object book_snapshot(std::int64_t id, double bid, double ask) {
    return {{"type", "snapshot"}, {"change_id", id}, {"timestamp", 1000 + id}, {"bids", levels({{bid, 5}, {bid - 1, 7}})},
            {"asks", levels({{ask, 4}, {ask + 1, 9}})}};
}

json::object book_change(std::int64_t id, std::int64_t prev, double bid, double amount) {
    return {{"type", "change"}, {"change_id", id}, {"prev_change_id", prev}, {"timestamp", 1000 + id},
            {"bids", levels({{bid, amount}}, amount > 0 ? "change" : "delete")}, {"asks", json::array{}}};
}

// Everything that defines a book's state, for exact comparison.
struct BookState {
    bool valid = false;
    std::int64_t change_id = 0;
    std::vector<std::pair<double, double>> bids, asks;
    bool operator==(const BookState&) const = default;
};

BookState state_of(const OrderBook& b) {
    BookState s;
    s.valid = b.valid();
    s.change_id = b.change_id();
    for (std::size_t i = 0; i < b.depth(BookSide::Bid); ++i) s.bids.emplace_back(b.level(BookSide::Bid, i).price, b.level(BookSide::Bid, i).amount);
    for (std::size_t i = 0; i < b.depth(BookSide::Ask); ++i) s.asks.emplace_back(b.level(BookSide::Ask, i).price, b.level(BookSide::Ask, i).amount);
    return s;
}

std::vector<Record> read_all(const std::string& file, std::vector<ReadStatus>* statuses = nullptr) {
    TickLogReader reader(file);
    std::vector<Record> out;
    Record r;
    for (;;) {
        const auto st = reader.next(r);
        if (statuses) statuses->push_back(st);
        if (st == ReadStatus::End || st == ReadStatus::Truncated) break;
        if (st == ReadStatus::Ok) out.push_back(r);
    }
    return out;
}

}  // namespace

TEST(crc32_matches_the_standard_check_value) {
    CHECK_EQ(crc32("123456789", 9), 0xCBF43926u);
    CHECK_EQ(crc32("6789", 4, crc32("12345", 5)), 0xCBF43926u);  // incremental == one shot
    CHECK_EQ(crc32("", 0), 0u);
}

TEST(spsc_ring_wraps_and_reports_full) {
    SpscByteRing ring(256);
    CHECK(ring.begin_write(ring.max_record() + 1) == nullptr);  // can never fit
    // Variable sizes so records land at every offset and wrap repeatedly.
    int written = 0, read = 0;
    for (int round = 0; round < 200; ++round) {
        const std::size_t n = 1 + static_cast<std::size_t>(round * 7 % 60);
        auto* p = ring.begin_write(n);
        REQUIRE(p != nullptr);
        std::memset(p, round & 0xFF, n);
        ring.commit_write();
        ++written;
        auto r = ring.begin_read();
        REQUIRE(r.size() == n);
        for (auto b : r) CHECK_EQ(static_cast<int>(b), round & 0xFF);
        ring.commit_read();
        ++read;
    }
    CHECK_EQ(written, read);
    CHECK(ring.begin_read().empty());
    // Fill it without reading: the producer is refused instead of overwriting.
    int accepted = 0;
    while (auto* p = ring.begin_write(40)) {
        std::memset(p, 1, 40);
        ring.commit_write();
        ++accepted;
    }
    CHECK(accepted >= 4 && accepted <= 6);  // 256 / 48-byte slots
    ring.begin_read();
    ring.commit_read();
    CHECK(ring.begin_write(40) != nullptr);  // one slot freed
}

TEST(spsc_ring_two_threads_deliver_every_record_in_order) {
    SpscByteRing ring(4096);
    constexpr std::uint32_t kN = 200'000;
    std::thread producer([&] {
        for (std::uint32_t i = 0; i < kN; ++i) {
            const std::size_t n = 4 + i % 97;
            std::byte* p;
            while (!(p = ring.begin_write(n))) std::this_thread::yield();
            std::memcpy(p, &i, 4);
            std::memset(p + 4, static_cast<int>(i & 0xFF), n - 4);
            ring.commit_write();
        }
    });
    std::uint32_t expect = 0;
    bool ok = true;
    while (expect < kN) {
        auto r = ring.begin_read();
        if (r.empty()) {
            std::this_thread::yield();
            continue;
        }
        std::uint32_t got;
        std::memcpy(&got, r.data(), 4);
        if (got != expect || r.size() != 4 + expect % 97 ||
            (r.size() > 4 && static_cast<unsigned>(r[r.size() - 1]) != (expect & 0xFF)))
            ok = false;
        ring.commit_read();
        ++expect;
    }
    producer.join();
    CHECK(ok);
    CHECK(ring.begin_read().empty());
}

TEST(tick_log_round_trip_with_rotation_and_repeated_instruments) {
    TempDir dir;
    {
        WriterOptions o;
        o.dir = dir.str();
        o.max_file_bytes = 1000;
        TickLogWriter w(o);
        w.write(header(MsgType::InstrumentDef, 1, 1'000'000'000), bytes("BTC-PERPETUAL"));
        for (std::uint64_t i = 2; i <= 30; ++i)
            w.write(header(MsgType::BookChange, i, 1'000'000'000 + static_cast<std::int64_t>(i)),
                    bytes("payload-" + std::to_string(i) + std::string(60, 'x')));
        CHECK(w.files_opened() >= 3);
    }
    const auto files = list_log_files(dir.str());
    REQUIRE(files.size() >= 3);
    std::uint64_t next = 1;
    for (std::size_t f = 0; f < files.size(); ++f) {
        std::vector<ReadStatus> st;
        const auto recs = read_all(files[f], &st);
        CHECK(st.back() == ReadStatus::End);
        REQUIRE(!recs.empty());
        // Every file starts with the instrument dictionary, so it can be read alone.
        CHECK(recs[0].type() == MsgType::InstrumentDef);
        CHECK_EQ(std::string(recs[0].text()), std::string("BTC-PERPETUAL"));
        if (f > 0) CHECK(recs[0].header.flags & kFlagRepeat);
        for (const auto& r : recs) {
            if (r.header.flags & kFlagRepeat) continue;
            CHECK_EQ(r.header.seq, next);
            ++next;
        }
    }
    CHECK_EQ(next, 31u);  // nothing lost across files
}

TEST(tick_log_skips_corrupt_records_and_detects_truncation) {
    TempDir dir;
    std::string file;
    const std::string payload(40, 'p');  // fixed size: record i starts at 32 + i * 96
    {
        WriterOptions o;
        o.dir = dir.str();
        TickLogWriter w(o);
        for (std::uint64_t i = 1; i <= 6; ++i) w.write(header(MsgType::BookChange, i, 5'000'000'000), bytes(payload));
        file = w.current_file();
    }
    auto at = [](int record) { return 32 + record * (56 + 40); };
    {
        std::fstream f(file, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(at(1) + 56 + 10);  // record 2 (seq 2): a payload byte
        f.put('X');
        f.seekp(at(3) + 8);  // record 4 (seq 4): the length field
        const std::uint32_t huge = 0x00FFFFFF;
        f.write(reinterpret_cast<const char*>(&huge), 4);
    }
    std::vector<ReadStatus> st;
    auto recs = read_all(file, &st);
    std::vector<std::uint64_t> seqs;
    for (const auto& r : recs) seqs.push_back(r.header.seq);
    CHECK(seqs == (std::vector<std::uint64_t>{1, 3, 5, 6}));  // the two damaged records cost only themselves
    int corrupt = 0;
    for (auto s : st) corrupt += s == ReadStatus::Corrupt;
    CHECK_EQ(corrupt, 2);
    CHECK(st.back() == ReadStatus::End);

    // Cut the file in the middle of the last record: reported as truncated, not corrupt.
    fs::resize_file(file, static_cast<std::uintmax_t>(at(6) - 20));
    st.clear();
    recs = read_all(file, &st);
    CHECK(st.back() == ReadStatus::Truncated);
    CHECK_EQ(recs.size(), 3u);  // 1, 3, 5
}

TEST(tick_log_index_seeks_by_wall_time) {
    TempDir dir;
    std::string file;
    {
        WriterOptions o;
        o.dir = dir.str();
        TickLogWriter w(o);
        w.write(header(MsgType::InstrumentDef, 1, 10'000'000'000), bytes("ETH-PERPETUAL"));
        for (std::uint64_t i = 2; i <= 50; ++i)  // 4 records per second
            w.write(header(MsgType::BookChange, i, 10'000'000'000 + static_cast<std::int64_t>(i) * 250'000'000),
                    bytes("x"));
        file = w.current_file();
    }
    TickLogReader reader(file);
    REQUIRE(reader.seek_wall(13'500'000'000));
    Record r;
    REQUIRE(reader.next(r) == ReadStatus::Ok);
    CHECK_EQ(r.header.wall_ns, 13'000'000'000);  // first record of second 13
    CHECK_EQ(reader.instruments().at(1), std::string("ETH-PERPETUAL"));  // dictionary read before the jump
}

TEST(recorder_drops_instead_of_blocking_and_the_gap_is_visible) {
    TempDir dir;
    RecorderOptions o;
    o.dir = dir.str();
    o.ring_bytes = 4096;
    std::uint64_t accepted = 0, rejected = 0;
    {
        Recorder rec(o);
        const std::string payload(500, 'f');
        // Not started yet: nothing drains, so the ring fills and the rest are dropped.
        for (int i = 0; i < 20; ++i)
            (rec.record(MsgType::BookChange, "BTC-PERPETUAL", i, i, payload) ? accepted : rejected)++;
        CHECK(rejected > 0);
        CHECK_EQ(rec.stats().dropped.load(), rejected);
        rec.start();
        rec.stop();
        CHECK_EQ(rec.stats().written.load(), accepted + 1);  // + the instrument definition
    }
    const auto files = list_log_files(dir.str());
    REQUIRE(files.size() == 1);
    const auto recs = read_all(files[0]);
    CHECK_EQ(recs.size(), accepted + 1);
    // The sequence numbers jump over exactly the dropped records.
    std::uint64_t missing = 0;
    for (std::size_t i = 1; i < recs.size(); ++i) missing += recs[i].header.seq - recs[i - 1].header.seq - 1;
    std::uint64_t after_last = 21 - recs.back().header.seq;  // records dropped after the last stored one
    CHECK_EQ(missing + after_last, rejected);
}

TEST(record_then_replay_rebuilds_identical_books) {
    const std::string kBook = "book.BTC-PERPETUAL.100ms";
    const std::string kTrades = "trades.BTC-PERPETUAL.100ms";
    std::atomic<int> book_subscribes{0};
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m != "public/subscribe") return;
        const auto& chans = req.at("params").at("channels").as_array();
        c.result(req, chans);
        for (const auto& v : chans) {
            const std::string ch(v.as_string());
            if (ch == kTrades) {
                c.notify(ch, json::array{{{"trade_id", "t1"}, {"price", 100.5}, {"amount", 10}, {"timestamp", 1001}}});
            } else if (ch == kBook && book_subscribes.fetch_add(1) == 0) {
                c.notify(ch, book_snapshot(1, 100, 101));
                c.notify(ch, book_change(2, 1, 100, 3));
                c.notify(ch, book_change(3, 2, 99.5, 2));
                c.notify(ch, book_change(5, 4, 99, 8));  // gap: the client resubscribes
            } else if (ch == kBook) {
                c.notify(ch, book_snapshot(10, 200, 201));
                c.notify(ch, book_change(11, 10, 199, 0));  // delete a level
                c.notify(ch, book_change(12, 11, 199.5, 6));
            }
        }
    });

    TempDir dir;
    std::mutex mu;
    BookState live;
    std::atomic<int> live_updates{0}, live_trades{0};
    {
        RecorderOptions ro;
        ro.dir = dir.str();
        Recorder recorder(ro);
        recorder.start();
        {
            deribit::Client client(options_for(server));
            client.set_recorder(&recorder);
            client.set_book_handler([&](const OrderBook& b, std::int64_t) {
                std::lock_guard lock(mu);
                live = state_of(b);
                live_updates.fetch_add(1);
            });
            client.set_notification_handler([&](std::string_view ch, const json::value&, std::int64_t) {
                if (ch == kTrades) live_trades.fetch_add(1);
            });
            client.start();
            client.subscribe_book("BTC-PERPETUAL");
            client.subscribe(kTrades);
            REQUIRE(wait_until([&] { return live_updates.load() >= 6 && live_trades.load() >= 1; }));
            client.stop();
        }
        recorder.stop();
        CHECK_EQ(recorder.stats().dropped.load(), 0u);
    }
    CHECK_EQ(live.change_id, 12);
    CHECK(live.valid);

    BookState replayed;
    int replay_updates = 0, replay_trades = 0;
    ReplayOptions opts;
    opts.path = dir.str();
    Replayer replayer(
        opts,
        [&](const OrderBook& b, std::int64_t) {
            replayed = state_of(b);
            ++replay_updates;
        },
        [&](std::string_view ch, const json::value& d, std::int64_t) {
            if (ch == kTrades && d.is_array()) ++replay_trades;
        });
    const auto r = replayer.run();
    CHECK(replayed == live);  // same levels, amounts and change_id
    CHECK_EQ(replay_updates, live_updates.load());
    CHECK_EQ(replay_trades, live_trades.load());
    CHECK_EQ(r.book_gaps, 1u);  // the change that skipped id 4
    CHECK_EQ(r.snapshots, 2u);
    CHECK_EQ(r.corrupt + r.truncated + r.missing, 0u);
    REQUIRE(replayer.books().contains("BTC-PERPETUAL"));
    CHECK(state_of(replayer.books().at("BTC-PERPETUAL")) == live);
}

TEST(replay_paces_original_timing_and_counts_corruption) {
    TempDir dir;
    std::string file;
    const std::string ch = "book.ETH-PERPETUAL.100ms";
    {
        WriterOptions o;
        o.dir = dir.str();
        TickLogWriter w(o);
        w.write(header(MsgType::InstrumentDef, 1, 1), bytes("ETH-PERPETUAL"));
        const std::string frames[] = {frame(ch, book_snapshot(1, 10, 11)), frame(ch, book_change(2, 1, 10, 4)),
                                      frame(ch, book_change(3, 2, 9.5, 1))};
        for (int i = 0; i < 3; ++i) {
            auto h = header(i == 0 ? MsgType::BookSnapshot : MsgType::BookChange, static_cast<std::uint64_t>(i + 2), 1);
            h.recv_ns = 1'000'000'000 + i * 60'000'000;  // 60 ms apart
            w.write(h, bytes(frames[i]));
        }
        file = w.current_file();
    }
    ReplayOptions opts;
    opts.path = file;
    opts.speed = 1;
    const auto timed = Replayer(opts, {}).run();
    CHECK_EQ(timed.book_updates, 3u);
    CHECK(timed.elapsed_ns >= 100'000'000);  // 120 ms of recorded gaps, allowing for clock granularity
    opts.speed = 0;
    const auto fast = Replayer(opts, {}).run();
    CHECK(fast.elapsed_ns < timed.elapsed_ns);

    // Damage the middle frame: it is skipped and counted; the next change then can't apply
    // in sequence, which replay reports as a book gap rather than building a wrong book.
    {
        std::fstream f(file, std::ios::in | std::ios::out | std::ios::binary);
        const auto def = 56 + std::string("ETH-PERPETUAL").size();
        const auto snap = 56 + frame(ch, book_snapshot(1, 10, 11)).size();
        f.seekp(static_cast<std::streamoff>(32 + def + snap + 56 + 5));
        f.put('#');
    }
    Replayer damaged(opts, {});
    const auto r = damaged.run();
    CHECK_EQ(r.corrupt, 1u);
    CHECK_EQ(r.book_updates, 1u);
    CHECK_EQ(r.book_gaps, 1u);
    CHECK(!damaged.books().at("ETH-PERPETUAL").valid());
}
