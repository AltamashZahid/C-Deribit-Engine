// Strategy plug-in tests: the runner wired to a real Client exactly as App wires it,
// talking to the fake TLS Deribit server (tests/fake_deribit.hpp).

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include <boost/json.hpp>

#include "deribit/client.hpp"
#include "fake_deribit.hpp"
#include "strategy/strategy_runner.hpp"
#include "strategy/top_of_book_logger.hpp"
#include "test.hpp"

using namespace de;
using namespace de::deribit;
using namespace de::strategy;
using namespace fake;
namespace json = boost::json;

namespace {

constexpr const char* kInst = "BTC-PERPETUAL";
constexpr const char* kBookCh = "book.BTC-PERPETUAL.100ms";
constexpr const char* kOrdersCh = "user.orders.BTC-PERPETUAL.raw";
constexpr const char* kTradesCh = "user.trades.BTC-PERPETUAL.raw";

// Client + runner wired the way main.cpp does it. The client is stopped before the
// runner is destroyed, even when a REQUIRE aborts the test.
struct Rig {
    Client client;
    StrategyRunner runner;
    explicit Rig(ClientOptions o, std::chrono::milliseconds timer = std::chrono::milliseconds(0))
        : client(std::move(o)), runner(client) {
        client.set_book_handler([this](const OrderBook& b, std::int64_t t) { runner.on_book(b, t); });
        client.set_notification_handler(
            [this](std::string_view ch, const json::value& d, std::int64_t t) { runner.on_notification(ch, d, t); });
        if (timer.count() > 0) client.set_timer_handler([this](std::int64_t now) { runner.on_timer(now); }, timer);
        client.start();
    }
    ~Rig() { client.stop(); }
};

// Runs `f` on the client's I/O thread and returns its result: the way the test thread
// reads strategy state without the strategy needing any synchronisation.
template <class F>
auto on_io(Client& c, F f) {
    using R = decltype(f());
    auto p = std::make_shared<std::promise<R>>();
    auto fut = p->get_future();
    REQUIRE(c.post([p, f]() mutable { p->set_value(f()); }));
    REQUIRE(fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    return fut.get();
}

template <class T>
T ready(std::future<T> f) {
    REQUIRE(f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    return f.get();
}

json::object snapshot(double bid, double ask, std::int64_t change_id = 1) {
    return {{"type", "snapshot"}, {"change_id", change_id}, {"timestamp", 1}, {"instrument_name", kInst},
            {"bids", levels({{bid, 5}})}, {"asks", levels({{ask, 5}})}};
}

json::object change(std::int64_t id, double bid, double amount) {
    return {{"type", "change"}, {"change_id", id}, {"prev_change_id", id - 1}, {"timestamp", id},
            {"bids", levels({{bid, amount}})}, {"asks", json::array{}}};
}

// Records every callback. State is touched only on the I/O thread; the atomics exist
// so the test thread can poll for progress.
struct Recorder : Strategy {
    explicit Recorder(Client& c) : client(c) {}
    Client& client;

    std::function<void(Recorder&, const OrderBook&, std::int64_t)> book_hook;
    std::function<void(Recorder&)> start_hook, stop_hook;

    int starts = 0, stops = 0, books = 0, timers = 0;
    bool off_thread = false;
    double last_bid = 0;
    std::int64_t last_recv_ns = 0;
    std::vector<std::string> orders, trades;
    std::atomic<int> books_seen{0}, orders_seen{0}, trades_seen{0}, timers_seen{0}, acks{0};

    std::string_view name() const noexcept override { return "recorder"; }
    void on_thread() {
        if (!client.on_io_thread()) off_thread = true;
    }
    void on_start() override {
        on_thread();
        ++starts;
        if (start_hook) start_hook(*this);
    }
    void on_stop() override {
        on_thread();
        ++stops;
        if (stop_hook) stop_hook(*this);
    }
    void on_book(const OrderBook& b, std::int64_t recv_ns) override {
        on_thread();
        ++books;
        if (auto bb = b.best_bid()) last_bid = bb->price;
        last_recv_ns = recv_ns;
        books_seen.fetch_add(1);
        if (book_hook) book_hook(*this, b, recv_ns);
    }
    void on_order_update(const json::value& o) override {
        on_thread();
        orders.emplace_back(o.at("order_id").as_string());  // copy out of the frame arena
        orders_seen.fetch_add(1);
    }
    void on_trade(const json::value& t) override {
        on_thread();
        trades.emplace_back(t.at("trade_id").as_string());
        trades_seen.fetch_add(1);
    }
    void on_timer(std::int64_t now_ns) override {
        on_thread();
        if (now_ns > 0) ++timers;
        timers_seen.fetch_add(1);
    }
    using Strategy::ctx;
};

// Server-side record of the order-entry requests the fake exchange received.
struct OrderLog {
    std::mutex mu;
    std::vector<json::object> requests;  // params of buy / cancel_by_label
    void add(const json::object& req) {
        std::lock_guard lock(mu);
        requests.push_back(req.at("params").as_object());
    }
    std::vector<json::object> get() {
        std::lock_guard lock(mu);
        return requests;
    }
};

bool book_subscribe(FakeDeribit::Conn& c, const json::object& req, const std::string& m, double bid, double ask) {
    if (m != "public/subscribe") return false;
    const std::string ch(req.at("params").at("channels").as_array()[0].as_string());
    c.result(req, json::array{json::value(ch)});
    c.notify(ch, snapshot(bid, ask));
    return true;
}

}  // namespace

TEST(strategy_sees_books_and_its_orders_carry_tick_to_send) {
    OrderLog log;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m == "public/subscribe") {
            const std::string ch(req.at("params").at("channels").as_array()[0].as_string());
            c.result(req, json::array{json::value(ch)});
            c.notify(ch, snapshot(100, 101));
            c.notify(ch, change(2, 100.5, 1));
        } else if (m == "private/buy") {
            log.add(req);
            c.result(req, {{"order", {{"order_id", "ord-s1"}, {"order_state", "open"}}}, {"trades", json::array{}}});
        }
    });
    Rig rig(options_for(server, true));
    auto rec = std::make_shared<Recorder>(rig.client);
    std::string acked_id;  // written in the order callback (I/O thread), read via on_io
    rec->book_hook = [&acked_id](Recorder& r, const OrderBook& b, std::int64_t) {
        if (r.books != 1) return;  // one order, from the first update only
        OrderRequest o;
        o.instrument = kInst;
        o.amount = 10;
        o.price = b.best_bid()->price - 10;
        o.post_only = true;
        o.label = "strat-test";
        r.ctx().place_order(o, [&r, &acked_id](RpcResult res) {
            if (res.ok()) acked_id = std::string(res.result.at("order").at("order_id").as_string());
            r.acks.fetch_add(1);
        });
    };
    REQUIRE(ready(rig.runner.enable(rec)));
    CHECK(rig.runner.active());
    rig.client.subscribe_book(kInst);
    REQUIRE(wait_until([&] { return rec->acks.load() == 1 && rec->books_seen.load() == 2; }));

    struct Seen {
        int starts, books;
        bool off_thread;
        double last_bid;
        std::int64_t last_recv_ns;
        std::string acked;
    };
    const auto s = on_io(rig.client, [&] {
        return Seen{rec->starts, rec->books, rec->off_thread, rec->last_bid, rec->last_recv_ns, acked_id};
    });
    CHECK_EQ(s.starts, 1);
    CHECK_EQ(s.books, 2);
    CHECK(!s.off_thread);
    CHECK_EQ(s.last_bid, 100.5);
    CHECK(s.last_recv_ns > 0);
    CHECK_EQ(s.acked, std::string("ord-s1"));

    const auto orders = log.get();
    REQUIRE(orders.size() == 1u);
    CHECK_EQ(orders[0].at("price").to_number<double>(), 90.0);
    CHECK_EQ(std::string(orders[0].at("label").as_string()), std::string("strat-test"));
    // Sent from on_book with the frame's receive time as origin: measured like "bench loop".
    CHECK_EQ(rig.client.tick_to_send_latency().count(), 1u);
    // The timed order's message size is recorded alongside its latency.
    CHECK_EQ(rig.client.stats().timed_sends.load(), 1u);
    CHECK(rig.client.stats().timed_send_bytes.load() > 50);
    CHECK_EQ(rig.client.stats().timed_send_bytes_max.load(), rig.client.stats().timed_send_bytes.load());
}

TEST(strategy_receives_user_orders_and_trades) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m != "private/subscribe") return;
        const auto& chans = req.at("params").at("channels").as_array();
        c.result(req, chans);
        for (const auto& v : chans) {
            const std::string ch(v.as_string());
            if (ch == kOrdersCh) {
                c.notify(ch, {{"order_id", "o-1"}, {"order_state", "open"}, {"instrument_name", kInst}});
            } else if (ch == kTradesCh) {
                c.notify(ch, json::array{{{"trade_id", "t-1"}, {"order_id", "o-1"}},
                                         {{"trade_id", "t-2"}, {"order_id", "o-1"}}});
                // Channels a strategy doesn't consume are not routed to it.
                c.notify("user.portfolio.btc", {{"equity", 1}});
                c.notify("ticker.BTC-PERPETUAL.raw", {{"order_id", "not-an-order"}, {"trade_id", "nope"}});
            }
        }
    });
    Rig rig(options_for(server, true));
    auto rec = std::make_shared<Recorder>(rig.client);
    REQUIRE(ready(rig.runner.enable(rec)));
    rig.client.subscribe(kOrdersCh);
    rig.client.subscribe(kTradesCh);
    REQUIRE(wait_until([&] { return rec->orders_seen.load() == 1 && rec->trades_seen.load() == 2; }));
    // A round trip after the extra notifications guarantees they have been processed.
    REQUIRE(rig.client.call("public/test", {}).get().ok());

    const auto got = on_io(rig.client, [&] { return std::make_pair(rec->orders, rec->trades); });
    CHECK_EQ(got.first.size(), 1u);
    CHECK_EQ(got.second.size(), 2u);
    if (got.first.size() == 1) CHECK_EQ(got.first[0], std::string("o-1"));
    if (got.second.size() == 2) {
        CHECK_EQ(got.second[0], std::string("t-1"));
        CHECK_EQ(got.second[1], std::string("t-2"));
    }
    CHECK(!on_io(rig.client, [&] { return rec->off_thread; }));
}

TEST(strategy_timer_fires_on_io_thread) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) { housekeeping(c, req, m); });
    Rig rig(options_for(server), std::chrono::milliseconds(20));
    auto rec = std::make_shared<Recorder>(rig.client);
    REQUIRE(ready(rig.runner.enable(rec)));
    REQUIRE(wait_until([&] { return rec->timers_seen.load() >= 3; }, 3000));
    const auto s = on_io(rig.client, [&] { return std::make_pair(rec->timers, rec->off_thread); });
    CHECK(s.first >= 3);
    CHECK(!s.second);
    // Disabled: the timer keeps running but nothing reaches the strategy any more.
    REQUIRE(ready(rig.runner.disable()));
    const int after_disable = rec->timers_seen.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    CHECK_EQ(rec->timers_seen.load(), after_disable);
}

TEST(strategy_that_throws_is_disabled_and_engine_keeps_running) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (book_subscribe(c, req, m, 100, 101)) return;
        if (m == "public/get_time") {  // push one more book update, then answer
            c.notify(kBookCh, change(2, 100.5, 1));
            c.result(req, 42);
        }
    });
    Rig rig(options_for(server));
    auto rec = std::make_shared<Recorder>(rig.client);
    rec->book_hook = [](Recorder&, const OrderBook&, std::int64_t) { throw std::runtime_error("boom"); };
    REQUIRE(ready(rig.runner.enable(rec)));
    rig.client.subscribe_book(kInst);
    REQUIRE(wait_until([&] { return !rig.runner.active(); }));
    CHECK_EQ(rig.runner.errors(), 1u);

    // The I/O thread survived: requests still work and the book is still maintained,
    // but the disabled strategy gets no more updates.
    auto r = rig.client.call("public/get_time", {}).get();
    REQUIRE(r.ok());
    CHECK_EQ(r.result.to_number<int>(), 42);
    const auto s = on_io(rig.client, [&] { return std::make_tuple(rec->starts, rec->stops, rec->books); });
    CHECK_EQ(std::get<0>(s), 1);
    CHECK_EQ(std::get<1>(s), 1);  // on_stop ran
    CHECK_EQ(std::get<2>(s), 1);
    CHECK_EQ(rig.client.stats().book_updates.load(), 2u);
    CHECK(ready(rig.runner.status()).empty());
}

TEST(strategy_disable_runs_on_stop_and_drops_late_responses) {
    OrderLog log;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m == "private/buy") {
            log.add(req);
            std::this_thread::sleep_for(std::chrono::milliseconds(300));  // answer after the disable
            c.result(req, {{"order", {{"order_id", "late"}}}, {"trades", json::array{}}});
        } else if (m == "private/cancel_by_label") {
            log.add(req);
            c.result(req, 1);
        }
    });
    Rig rig(options_for(server, true));
    auto rec = std::make_shared<Recorder>(rig.client);
    rec->start_hook = [](Recorder& r) {
        OrderRequest o;
        o.instrument = kInst;
        o.amount = 10;
        o.price = 1;
        o.label = "strat-late";
        r.ctx().place_order(o, [&r](RpcResult) { r.acks.fetch_add(1); });
    };
    rec->stop_hook = [](Recorder& r) { r.ctx().cancel_by_label("strat-late"); };
    REQUIRE(ready(rig.runner.enable(rec)));
    REQUIRE(wait_until([&] { return log.get().size() == 1; }));  // buy reached the exchange
    CHECK(ready(rig.runner.disable()));
    CHECK(!ready(rig.runner.disable()));  // nothing left to stop

    // on_stop's cancel_by_label still goes out; the buy's late reply is not delivered.
    REQUIRE(wait_until([&] { return log.get().size() == 2; }));
    REQUIRE(rig.client.call("public/test", {}).get().ok());  // both replies processed by now
    CHECK_EQ(std::string(log.get()[1].at("label").as_string()), std::string("strat-late"));
    CHECK_EQ(rec->acks.load(), 0);
    const auto s = on_io(rig.client, [&] { return std::make_pair(rec->starts, rec->stops); });
    CHECK_EQ(s.first, 1);
    CHECK_EQ(s.second, 1);
}

TEST(strategy_enable_replaces_running_strategy) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) { housekeeping(c, req, m); });
    Rig rig(options_for(server));
    auto a = std::make_shared<Recorder>(rig.client);
    auto b = std::make_shared<Recorder>(rig.client);
    REQUIRE(ready(rig.runner.enable(a)));
    REQUIRE(ready(rig.runner.enable(b)));
    const auto s = on_io(rig.client, [&] { return std::make_tuple(a->starts, a->stops, b->starts, b->stops); });
    CHECK_EQ(std::get<0>(s), 1);
    CHECK_EQ(std::get<1>(s), 1);
    CHECK_EQ(std::get<2>(s), 1);
    CHECK_EQ(std::get<3>(s), 0);
    CHECK_EQ(ready(rig.runner.status()), std::string("recorder"));
}

TEST(strategy_control_after_client_stopped_fails_cleanly) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) { housekeeping(c, req, m); });
    Rig rig(options_for(server));
    rig.client.stop();
    CHECK(!ready(rig.runner.enable(std::make_shared<Recorder>(rig.client))));
    CHECK(!ready(rig.runner.disable()));
    CHECK(ready(rig.runner.status()).empty());
}

// ---- the example strategy ----------------------------------------------------------------

TEST(toplog_probe_price_rounds_down_below_the_bid) {
    CHECK_EQ(TopOfBookLogger::probe_price(50000, 0.01, 0.5), 49500.0);
    CHECK_EQ(TopOfBookLogger::probe_price(100.3, 0.01, 0.5), 99.0);
    CHECK_EQ(TopOfBookLogger::probe_price(100, 0.0, 0.5), 99.5);  // never at or above the bid
    CHECK_EQ(TopOfBookLogger::probe_price(0.5, 0.0, 0.5), 0.0);   // no valid price
    CHECK_EQ(TopOfBookLogger::probe_price(0, 0.01, 0.5), 0.0);
}

TEST(toplog_logs_top_of_book_and_places_nothing_by_default) {
    OrderLog log;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m == "public/subscribe") {
            const std::string ch(req.at("params").at("channels").as_array()[0].as_string());
            c.result(req, json::array{json::value(ch)});
            c.notify(ch, snapshot(100, 101));
            c.notify(ch, change(2, 100.5, 1));
        } else if (m.starts_with("private/")) {
            log.add(req);
            c.result(req, json::value());
        }
    });
    Rig rig(options_for(server, true));
    TopOfBookLogger::Options o;
    o.instrument = kInst;
    auto s = std::make_shared<TopOfBookLogger>(o);
    CHECK_EQ(s->instruments().size(), 1u);
    REQUIRE(s->channels().size() == 2u);
    CHECK_EQ(s->channels()[0], std::string(kOrdersCh));
    CHECK_EQ(s->channels()[1], std::string(kTradesCh));

    REQUIRE(ready(rig.runner.enable(s)));
    rig.client.subscribe_book(kInst);
    std::string st;
    REQUIRE(wait_until([&] {
        st = ready(rig.runner.status());
        return st.find("book_updates=2") != std::string::npos;
    }));
    CHECK(st.find("toplog: BTC-PERPETUAL bid 100.5 x 1 | ask 101 x 5") != std::string::npos);
    CHECK(st.find("top_changes=2") != std::string::npos);
    CHECK(st.find("probe=off") != std::string::npos);
    REQUIRE(ready(rig.runner.disable()));
    REQUIRE(rig.client.call("public/test", {}).get().ok());
    CHECK(log.get().empty());  // no buy, and nothing to cancel on stop
}

TEST(toplog_probe_sends_one_post_only_order_and_cancels_it_on_stop) {
    OrderLog log;
    std::atomic<int> buys{0};
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m == "public/subscribe") {
            const std::string ch(req.at("params").at("channels").as_array()[0].as_string());
            c.result(req, json::array{json::value(ch)});
            c.notify(ch, snapshot(50000, 50000.5));
            c.notify(ch, change(2, 49999.5, 3));  // more updates must not send more orders
            c.notify(ch, change(3, 49999, 2));
        } else if (m == "private/buy") {
            log.add(req);
            ++buys;
            c.result(req, {{"order", {{"order_id", "ord-p1"}, {"order_state", "open"}}}, {"trades", json::array{}}});
        } else if (m == "private/cancel_by_label") {
            log.add(req);
            c.result(req, 1);
        }
    });
    Rig rig(options_for(server, true));
    TopOfBookLogger::Options o;
    o.instrument = kInst;
    o.probe = true;
    o.tick_size = 0.5;
    o.probe_amount = 10;
    REQUIRE(ready(rig.runner.enable(std::make_shared<TopOfBookLogger>(o))));
    rig.client.subscribe_book(kInst);
    REQUIRE(wait_until([&] { return ready(rig.runner.status()).find("probe=ord-p1") != std::string::npos; }));
    CHECK(ready(rig.runner.status()).find("book_updates=3") != std::string::npos);
    CHECK_EQ(buys.load(), 1);

    REQUIRE(ready(rig.runner.disable()));
    REQUIRE(wait_until([&] { return log.get().size() == 2; }));
    const auto reqs = log.get();
    CHECK_EQ(reqs[0].at("price").to_number<double>(), 49500.0);
    CHECK_EQ(reqs[0].at("amount").to_number<double>(), 10.0);
    CHECK(reqs[0].at("post_only").as_bool());
    CHECK_EQ(std::string(reqs[0].at("label").as_string()), std::string("de-strategy"));
    CHECK_EQ(std::string(reqs[1].at("label").as_string()), std::string("de-strategy"));
    CHECK_EQ(rig.client.tick_to_send_latency().count(), 1u);
}

TEST(toplog_rejects_incomplete_options) {
    bool threw = false;
    try {
        TopOfBookLogger::Options o;
        o.instrument = kInst;
        o.probe = true;  // no tick size / amount
        TopOfBookLogger t(o);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    CHECK(threw);
}
