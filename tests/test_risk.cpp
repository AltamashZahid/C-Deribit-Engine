// Risk alerts: the monitor's rules (pure, driven with fixed timestamps), the notifier and
// its sinks, the server broadcast, and the monitor wired to a real Client against the fake
// TLS Deribit server (portfolio notifications + positions polling).

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <boost/asio/connect.hpp>
#include <boost/json.hpp>

#include "deribit/client.hpp"
#include "fake_deribit.hpp"
#include "risk/notifier.hpp"
#include "risk/risk_monitor.hpp"
#include "server/md_server.hpp"
#include "test.hpp"

using namespace de;
using namespace de::risk;
using namespace fake;
namespace json = boost::json;

namespace {

constexpr std::int64_t kSec = 1'000'000'000;

// Collects alerts; safe to read from the test thread while another thread adds.
struct Alerts {
    std::mutex mu;
    std::vector<Alert> list;
    RiskMonitor::AlertHandler handler() {
        return [this](const Alert& a) {
            std::lock_guard lock(mu);
            list.push_back(a);
        };
    }
    std::vector<Alert> take() {
        std::lock_guard lock(mu);
        auto out = std::move(list);
        list.clear();
        return out;
    }
    std::size_t size() {
        std::lock_guard lock(mu);
        return list.size();
    }
    std::vector<Alert> snapshot() {
        std::lock_guard lock(mu);
        return list;
    }
};

RiskLimits no_repeat() {
    RiskLimits l;
    l.repeat_ms = 0;
    return l;
}

json::object portfolio(const char* ccy, double equity, double mm) {
    return {{"currency", ccy}, {"equity", equity}, {"maintenance_margin", mm}, {"initial_margin", mm * 1.5}};
}

json::object position(const char* inst, double size, double mark, json::value liq) {
    return {{"instrument_name", inst}, {"size", size}, {"mark_price", mark}, {"estimated_liquidation_price", liq},
            {"direction", size > 0 ? "buy" : "sell"}, {"kind", "future"}};
}

}  // namespace

TEST(risk_margin_levels_with_hysteresis) {
    Alerts got;
    RiskMonitor m(no_repeat(), got.handler());
    std::int64_t t = kSec;
    auto feed = [&](double mm) { m.on_portfolio(portfolio("BTC", 1.0, mm), t += kSec); };

    feed(0.30);  // 30%: fine
    CHECK_EQ(got.size(), 0u);
    feed(0.55);  // warn at 50%
    auto a = got.take();
    REQUIRE(a.size() == 1);
    CHECK(a[0].level == Level::Warning);
    CHECK(a[0].previous == Level::Ok);
    CHECK_EQ(a[0].rule, std::string("margin"));
    CHECK_EQ(a[0].subject, std::string("BTC"));
    CHECK_NEAR(a[0].value, 0.55, 1e-9);
    CHECK_NEAR(a[0].threshold, 0.50, 1e-9);
    feed(0.85);  // critical at 80%
    a = got.take();
    REQUIRE(a.size() == 1);
    CHECK(a[0].level == Level::Critical);
    CHECK(a[0].previous == Level::Warning);
    feed(0.75);  // under 80% but not under 72% (10% band): stays critical, no alert
    CHECK_EQ(got.size(), 0u);
    CHECK(m.worst() == Level::Critical);
    feed(0.60);  // clearly under critical: back to warning
    a = got.take();
    REQUIRE(a.size() == 1);
    CHECK(a[0].level == Level::Warning);
    feed(0.47);  // under 50% but not under 45%: stays warning
    CHECK_EQ(got.size(), 0u);
    feed(0.40);  // recovered
    a = got.take();
    REQUIRE(a.size() == 1);
    CHECK(a[0].recovered());
    CHECK(a[0].previous == Level::Warning);
    CHECK(m.worst() == Level::Ok);
}

TEST(risk_jump_straight_to_critical_and_negative_equity) {
    Alerts got;
    RiskMonitor m(no_repeat(), got.handler());
    m.on_portfolio(portfolio("ETH", 2.0, 1.9), kSec);  // 95%
    auto a = got.take();
    REQUIRE(a.size() == 1);
    CHECK(a[0].level == Level::Critical);
    CHECK(a[0].previous == Level::Ok);

    // Equity wiped out while margin is still in use: the worst case, never "0% usage".
    m.on_portfolio(portfolio("USDC", 0.0, 50.0), 2 * kSec);
    a = got.take();
    REQUIRE(a.size() == 1);
    CHECK_EQ(a[0].subject, std::string("USDC"));
    CHECK(a[0].level == Level::Critical);

    // An empty wallet produces no rules and no alerts.
    m.on_portfolio(portfolio("USDT", 0.0, 0.0), 3 * kSec);
    CHECK_EQ(got.size(), 0u);
    for (const auto& r : m.status(3 * kSec)) CHECK(r.subject != "USDT");
}

TEST(risk_drawdown_from_session_peak) {
    Alerts got;
    RiskMonitor m(no_repeat(), got.handler());
    std::int64_t t = 0;
    auto feed = [&](double eq) { m.on_portfolio(portfolio("BTC", eq, 0.0), t += kSec); };

    feed(1.00);
    feed(1.20);  // new peak
    feed(1.15);  // -4.2%: below the 5% warning
    CHECK_EQ(got.size(), 0u);
    feed(1.12);  // -6.7%
    auto a = got.take();
    REQUIRE(a.size() == 1);
    CHECK_EQ(a[0].rule, std::string("drawdown"));
    CHECK(a[0].level == Level::Warning);
    CHECK_NEAR(a[0].value, 0.08 / 1.2, 1e-9);
    feed(1.05);  // -12.5%
    a = got.take();
    REQUIRE(a.size() == 1);
    CHECK(a[0].level == Level::Critical);
    CHECK(a[0].message.find("1.2") != std::string::npos);  // names the peak

    // After a withdrawal the user resets the peak: the current equity becomes the new peak.
    m.reset_peaks();
    feed(1.05);
    a = got.take();
    REQUIRE(a.size() == 1);
    CHECK(a[0].recovered());
}

TEST(risk_liquidation_distance_and_closed_positions) {
    Alerts got;
    RiskMonitor m(no_repeat(), got.handler());
    auto poll = [&](const char* ccy, json::array positions, std::int64_t t) { m.on_positions(ccy, positions, t); };

    // 8.3% from liquidation: warning (10%); the option has no liquidation price: ignored.
    poll("BTC",
         {position("BTC-PERPETUAL", 1000, 60000, 55000), position("BTC-27DEC26-80000-C", 1, 0.05, nullptr)}, kSec);
    auto a = got.take();
    REQUIRE(a.size() == 1);
    CHECK_EQ(a[0].rule, std::string("liquidation"));
    CHECK_EQ(a[0].subject, std::string("BTC-PERPETUAL"));
    CHECK(a[0].level == Level::Warning);
    CHECK_NEAR(a[0].value, 5000.0 / 60000.0, 1e-9);
    CHECK(a[0].message.find("long") != std::string::npos);

    // Short position, price moving up towards its liquidation price: 4.2% away -> critical.
    poll("BTC", {position("BTC-PERPETUAL", 1000, 60000, 57500), position("BTC-27DEC26", -500, 60000, 62400)},
         2 * kSec);
    a = got.take();
    REQUIRE(a.size() == 2);
    CHECK(a[0].level == Level::Critical);  // BTC-PERPETUAL 4.2%
    CHECK_EQ(a[1].subject, std::string("BTC-27DEC26"));
    CHECK(a[1].level == Level::Critical);  // 4.0%
    CHECK(a[1].message.find("short") != std::string::npos);

    // An ETH poll doesn't touch BTC positions.
    poll("ETH", {}, 3 * kSec);
    CHECK_EQ(got.size(), 0u);

    // The future is closed (size 0), the perpetual disappears from the list: both cleared.
    poll("BTC", {position("BTC-27DEC26", 0, 60000, 0)}, 4 * kSec);
    a = got.take();
    REQUIRE(a.size() == 2);
    for (const auto& x : a) {
        CHECK(x.recovered());
        CHECK(x.previous == Level::Critical);
        CHECK(x.message.find("position closed") != std::string::npos);
    }
    CHECK(m.status(4 * kSec).empty());
}

TEST(risk_reminders_while_in_breach) {
    Alerts got;
    RiskLimits l;
    l.repeat_ms = 1000;
    RiskMonitor m(l, got.handler());
    m.on_portfolio(portfolio("BTC", 1.0, 0.6), kSec);
    CHECK_EQ(got.take().size(), 1u);
    m.on_portfolio(portfolio("BTC", 1.0, 0.6), kSec + kSec / 2);  // too soon
    CHECK_EQ(got.size(), 0u);
    m.on_portfolio(portfolio("BTC", 1.0, 0.62), 2 * kSec + kSec / 10);
    auto a = got.take();
    REQUIRE(a.size() == 1);
    CHECK(a[0].repeat);
    CHECK(a[0].level == Level::Warning);
    CHECK(a[0].message.rfind("still: ", 0) == 0);
    CHECK_EQ(m.alerts_sent(), 2u);
}

TEST(risk_limits_change_and_test_alert_and_json) {
    Alerts got;
    RiskMonitor m(no_repeat(), got.handler());
    m.on_portfolio(portfolio("BTC", 1.0, 0.3), kSec);
    CHECK_EQ(got.size(), 0u);
    auto l = m.limits();
    l.margin_warn = 0.25;
    m.set_limits(l);
    m.on_portfolio(portfolio("BTC", 1.0, 0.3), 2 * kSec);
    auto a = got.take();
    REQUIRE(a.size() == 1);
    CHECK(a[0].level == Level::Warning);

    m.send_test_alert(3 * kSec);
    a = got.take();
    REQUIRE(a.size() == 1);
    CHECK_EQ(a[0].rule, std::string("test"));

    const auto v = json::parse(to_json(a[0])).as_object();
    CHECK_EQ(std::string(v.at("type").as_string()), std::string("alert"));
    CHECK_EQ(std::string(v.at("level").as_string()), std::string("warning"));
    CHECK_EQ(std::string(v.at("rule").as_string()), std::string("test"));
    CHECK(v.at("text").as_string().size() > 0);
    CHECK(v.at("time_ms").as_int64() > 0);

    // Only user.portfolio.* is consumed from the notification stream.
    m.on_notification("user.orders.any.any.raw", portfolio("ETH", 1.0, 0.99), 4 * kSec);
    CHECK_EQ(got.size(), 0u);
    m.on_notification("user.portfolio.eth", portfolio("eth", 1.0, 0.99), 4 * kSec);
    a = got.take();
    REQUIRE(a.size() == 1);
    CHECK_EQ(a[0].subject, std::string("ETH"));
    CHECK(RiskMonitor::channels({"BTC", "usdc"}) == (std::vector<std::string>{"user.portfolio.btc", "user.portfolio.usdc"}));
}

TEST(notifier_delivers_off_thread_in_order_and_drops_when_full) {
    std::mutex mu;
    std::vector<std::string> seen;
    std::atomic<bool> other_thread{true};
    const auto caller = std::this_thread::get_id();

    Notifier n(3);
    n.add_sink("first", [&](const Alert& a) {
        if (std::this_thread::get_id() == caller) other_thread = false;
        std::lock_guard lock(mu);
        seen.push_back("first:" + a.subject);
    });
    n.add_sink("broken", [](const Alert&) { throw std::runtime_error("webhook down"); });
    n.add_sink("second", [&](const Alert& a) {
        std::lock_guard lock(mu);
        seen.push_back("second:" + a.subject);
    });
    CHECK(n.sink_names() == (std::vector<std::string>{"first", "broken", "second"}));

    // Not started yet: the queue holds 3, the 4th is dropped and counted.
    for (const char* s : {"a", "b", "c", "d"}) {
        Alert a;
        a.subject = s;
        n.push(a);
    }
    CHECK_EQ(n.dropped(), 1u);
    n.start();
    n.stop();  // drains before returning
    CHECK_EQ(n.delivered(), 3u);
    CHECK(other_thread.load());
    // A throwing sink doesn't stop the ones after it.
    CHECK(seen == (std::vector<std::string>{"first:a", "second:a", "first:b", "second:b", "first:c", "second:c"}));
}

TEST(notifier_command_sink_gets_alert_json_on_stdin) {
    const auto path = std::filesystem::temp_directory_path() /
                      ("de_alert_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".json");
#ifdef _WIN32
    const std::string cmd = "more > \"" + path.string() + "\"";
#else
    const std::string cmd = "cat > '" + path.string() + "'";
#endif
    Notifier n;
    n.add_sink("command", command_sink(cmd));
    n.start();
    Alert a;
    a.level = Level::Critical;
    a.rule = "margin";
    a.subject = "BTC";
    a.message = "BTC margin usage 91.0% $(rm -rf /) `whoami`";  // must stay data, never shell
    n.push(a);
    n.stop();

    std::ifstream in(path);
    REQUIRE(in.good());
    std::stringstream ss;
    ss << in.rdbuf();
    in.close();
    std::filesystem::remove(path);
    const auto v = json::parse(ss.str()).as_object();
    CHECK_EQ(std::string(v.at("level").as_string()), std::string("critical"));
    CHECK_EQ(std::string(v.at("subject").as_string()), std::string("BTC"));
    CHECK_EQ(std::string(v.at("text").as_string()), a.message);
}

TEST(server_broadcast_reaches_unsubscribed_clients) {
    namespace asio = boost::asio;
    namespace websocket = boost::beast::websocket;
    using tcp = asio::ip::tcp;

    ServerOptions o;
    o.port = 0;
    MarketDataServer server(o, {});
    server.start();
    asio::io_context io;
    websocket::stream<tcp::socket> ws(io);
    tcp::resolver resolver(io);
    asio::connect(ws.next_layer(), resolver.resolve("127.0.0.1", std::to_string(server.port())));
    ws.handshake("127.0.0.1", "/");
    auto recv = [&] {
        boost::beast::flat_buffer b;
        ws.read(b);
        return json::parse(boost::beast::buffers_to_string(b.data())).as_object();
    };
    ws.write(asio::buffer(std::string(R"({"op":"ping"})")));
    CHECK_EQ(std::string(recv().at("type").as_string()), std::string("pong"));  // session registered

    Alert a;
    a.level = Level::Warning;
    a.rule = "margin";
    a.subject = "BTC";
    a.message = "first";
    server.broadcast(std::make_shared<const std::string>(to_json(a)));
    a.message = "second";
    server.broadcast(std::make_shared<const std::string>(to_json(a)));
    // Both arrive, in order: alerts are never conflated like book snapshots.
    auto m1 = recv(), m2 = recv();
    CHECK_EQ(std::string(m1.at("type").as_string()), std::string("alert"));
    CHECK_EQ(std::string(m1.at("text").as_string()), std::string("first"));
    CHECK_EQ(std::string(m2.at("text").as_string()), std::string("second"));
    server.stop();
}

TEST(risk_monitor_wired_to_client_portfolio_and_positions) {
    std::atomic<int> polls{0};
    std::mutex mu;
    std::vector<std::string> poll_currencies;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m == "private/subscribe") {
            const auto& chans = req.at("params").at("channels").as_array();
            c.result(req, chans);
            for (const auto& v : chans)
                if (v.as_string() == "user.portfolio.btc")
                    c.notify("user.portfolio.btc", portfolio("BTC", 1.0, 0.9));  // 90%: critical
        } else if (m == "private/get_positions") {
            const std::string ccy(req.at("params").at("currency").as_string());
            {
                std::lock_guard lock(mu);
                poll_currencies.push_back(ccy);
            }
            polls.fetch_add(1);
            if (ccy == "BTC") c.result(req, json::array{position("BTC-PERPETUAL", 2000, 60000, 56000)});  // 6.7%
            else c.result(req, json::array{});
        }
    });

    Alerts got;
    RiskMonitor monitor(no_repeat(), got.handler());
    const std::vector<std::string> currencies{"BTC", "ETH"};
    {
        deribit::Client client(options_for(server, true));
        client.set_notification_handler(
            [&](std::string_view ch, const json::value& d, std::int64_t t) { monitor.on_notification(ch, d, t); });
        client.set_timer_handler([&](std::int64_t now) { monitor.poll(client, currencies, 200, now); },
                                 std::chrono::milliseconds(20));
        client.start();
        for (const auto& ch : RiskMonitor::channels(currencies)) client.subscribe(ch);

        CHECK(wait_until([&] { return got.size() >= 2; }));
        CHECK(wait_until([&] { return polls.load() >= 4; }));  // polled again after poll_ms
        client.stop();
    }
    const auto alerts = got.snapshot();
    bool margin = false, liquidation = false;
    for (const auto& a : alerts) {
        if (a.rule == "margin" && a.subject == "BTC" && a.level == Level::Critical) margin = true;
        if (a.rule == "liquidation" && a.subject == "BTC-PERPETUAL" && a.level == Level::Warning) liquidation = true;
    }
    CHECK(margin);
    CHECK(liquidation);
    CHECK_EQ(alerts.size(), 2u);  // repeated polls with the same values don't re-alert
    std::lock_guard lock(mu);
    REQUIRE(poll_currencies.size() >= 2);
    CHECK_EQ(poll_currencies[0], std::string("BTC"));
    CHECK_EQ(poll_currencies[1], std::string("ETH"));
}
