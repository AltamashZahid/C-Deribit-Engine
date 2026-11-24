// Client tests against a local fake Deribit server that speaks real TLS + WebSocket
// (tests/fake_deribit.hpp).

#include <algorithm>
#include <atomic>
#include <chrono>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <boost/json.hpp>

#include "deribit/client.hpp"
#include "fake_deribit.hpp"
#include "test.hpp"

using namespace de;
using namespace de::deribit;
using namespace fake;
namespace json = boost::json;

TEST(client_authenticates_then_places_order) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m == "private/buy") {
            const auto& p = req.at("params").as_object();
            c.result(req, {{"order", {{"order_id", "ord-1"}, {"order_state", "open"}, {"price", p.at("price")},
                                      {"amount", p.at("amount")}, {"post_only", p.at("post_only")}}},
                           {"trades", json::array{}}});
        }
    });
    Client client(options_for(server, true));
    client.start();
    OrderRequest o;
    o.instrument = "BTC-PERPETUAL";
    o.amount = 10;
    o.price = 50000.5;
    o.post_only = true;
    auto r = client.place_order(o).get();  // queued until the session is authenticated
    REQUIRE(r.ok());
    CHECK_EQ(std::string(r.result.at("order").at("order_id").as_string()), std::string("ord-1"));
    CHECK_EQ(r.result.at("order").at("price").to_number<double>(), 50000.5);
    CHECK(r.latency_ns > 0);
    CHECK(client.authenticated());
    const auto log = server.log();
    const auto auth = std::find(log.begin(), log.end(), "1:public/auth");
    const auto buy = std::find(log.begin(), log.end(), "1:private/buy");
    CHECK(auth != log.end() && buy != log.end() && auth < buy);
    CHECK_EQ(client.order_latency().count(), 1u);
    client.stop();
}

TEST(client_reports_exchange_errors) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m == "private/sell") c.error(req, 10009, "not_enough_funds");
    });
    Client client(options_for(server, true));
    client.start();
    OrderRequest o;
    o.instrument = "BTC-PERPETUAL";
    o.side = OrderSide::Sell;
    o.amount = 10;
    o.type = "market";
    auto r = client.place_order(o).get();
    REQUIRE(!r.ok());
    CHECK_EQ(r.error->code, 10009);
    CHECK(r.error->message.find("not_enough_funds") != std::string::npos);
    client.stop();
}

TEST(client_retries_rate_limited_requests) {
    std::atomic<int> calls{0};
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m == "public/get_time") {
            if (++calls == 1) c.error(req, 10028, "too_many_requests");
            else c.result(req, 1234);
        }
    });
    Client client(options_for(server));
    client.start();
    auto r = client.call("public/get_time", {}).get();
    REQUIRE(r.ok());
    CHECK_EQ(r.result.to_number<int>(), 1234);
    CHECK_EQ(calls.load(), 2);
    CHECK_EQ(client.stats().rate_limit_retries.load(), 1u);
    client.stop();
}

TEST(client_private_call_without_credentials_fails_fast) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) { housekeeping(c, req, m); });
    Client client(options_for(server));
    client.start();
    auto r = client.get_positions("BTC").get();
    REQUIRE(!r.ok());
    CHECK_EQ(r.error->code, errc::not_authenticated);
    client.stop();
}

TEST(client_failed_auth_fails_private_requests) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (m == "public/auth") return c.error(req, 13004, "invalid_credentials");
        housekeeping(c, req, m);
    });
    Client client(options_for(server, true));
    client.start();
    auto r = client.get_positions("BTC").get();
    REQUIRE(!r.ok());
    CHECK_EQ(r.error->code, errc::not_authenticated);
    CHECK(r.error->message.find("invalid_credentials") != std::string::npos);
    CHECK(!client.authenticated());
    client.stop();
}

TEST(client_request_times_out) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        housekeeping(c, req, m);  // never answers public/get_time
    });
    auto opts = options_for(server);
    opts.request_timeout_ms = 300;
    Client client(opts);
    client.start();
    const auto start = std::chrono::steady_clock::now();
    auto r = client.call("public/get_time", {}).get();
    const auto elapsed = std::chrono::steady_clock::now() - start;
    REQUIRE(!r.ok());
    CHECK_EQ(r.error->code, errc::timeout);
    CHECK(elapsed >= std::chrono::milliseconds(250) && elapsed < std::chrono::seconds(3));
    CHECK_EQ(client.stats().timeouts.load(), 1u);
    client.stop();
}

TEST(client_maintains_book_and_resyncs_after_gap) {
    std::atomic<int> subscribes{0};
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m != "public/subscribe") return;
        const std::string ch(req.at("params").at("channels").as_array()[0].as_string());
        c.result(req, json::array{json::value(ch)});
        if (++subscribes == 1) {
            c.notify(ch, {{"type", "snapshot"}, {"change_id", 1}, {"timestamp", 1}, {"instrument_name", "BTC-PERPETUAL"},
                          {"bids", levels({{100, 5}, {99, 5}})}, {"asks", levels({{101, 5}})}});
            c.notify(ch, {{"type", "change"}, {"change_id", 2}, {"prev_change_id", 1}, {"timestamp", 2},
                          {"bids", levels({{100.5, 1}})}, {"asks", json::array{}}});
            // change_id 3..5 "lost": this one doesn't follow 2
            c.notify(ch, {{"type", "change"}, {"change_id", 6}, {"prev_change_id", 5}, {"timestamp", 6},
                          {"bids", levels({{98, 1}})}, {"asks", json::array{}}});
        } else {
            c.notify(ch, {{"type", "snapshot"}, {"change_id", 10}, {"timestamp", 10}, {"instrument_name", "BTC-PERPETUAL"},
                          {"bids", levels({{100, 7}})}, {"asks", levels({{100.5, 2}})}});
        }
    });
    Client client(options_for(server));
    std::mutex mu;
    std::vector<std::int64_t> change_ids;
    double last_best_bid = 0;
    client.set_book_handler([&](const OrderBook& b, std::int64_t) {
        std::lock_guard lock(mu);
        change_ids.push_back(b.change_id());
        last_best_bid = b.best_bid()->price;
    });
    client.subscribe_book("BTC-PERPETUAL");
    client.start();
    REQUIRE(wait_until([&] {
        std::lock_guard lock(mu);
        return change_ids.size() == 3;
    }));
    {
        std::lock_guard lock(mu);
        CHECK(change_ids == std::vector<std::int64_t>({1, 2, 10}));  // the gapped update was never applied
        CHECK_EQ(last_best_bid, 100.0);
    }
    CHECK(server.saw("1:public/unsubscribe"));
    CHECK_EQ(subscribes.load(), 2);
    CHECK_EQ(client.stats().book_resyncs.load(), 1u);
    CHECK_EQ(client.md_latency().count(), 3u);
    client.stop();
}

TEST(client_reconnects_resubscribes_and_fails_inflight) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m)) return;
        if (m == "public/subscribe") return c.result(req, req.at("params").at("channels"));
        if (m == "public/get_time" && c.index == 1) c.drop = true;  // die mid-request
        else if (m == "public/get_time") c.result(req, 42);
    });
    Client client(options_for(server));
    client.subscribe("ticker.BTC-PERPETUAL.100ms");
    client.start();
    REQUIRE(wait_until([&] { return server.saw("1:public/subscribe"); }));
    auto lost = client.call("public/get_time", {}).get();
    REQUIRE(!lost.ok());
    CHECK_EQ(lost.error->code, errc::disconnected);
    // Backoff starts at ~500 ms; the subscription must be restored on the new connection.
    CHECK(wait_until([&] { return server.saw("2:public/subscribe"); }));
    auto r = client.call("public/get_time", {}).get();
    REQUIRE(r.ok());
    CHECK_EQ(r.result.to_number<int>(), 42);
    CHECK_EQ(server.connections(), 2);
    CHECK_EQ(client.stats().disconnects.load(), 1u);
    client.stop();
}

TEST(client_answers_heartbeat_test_request) {
    FakeDeribit server([](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        housekeeping(c, req, m);
        if (m == "public/set_heartbeat")
            c.send(json::object{{"jsonrpc", "2.0"}, {"method", "heartbeat"}, {"params", {{"type", "test_request"}}}});
    });
    Client client(options_for(server));
    client.start();
    CHECK(wait_until([&] { return server.saw("1:public/test"); }));
    client.stop();
}

TEST(client_stop_fails_queued_requests_and_rejects_new_ones) {
    // Nothing listens on this port, so the client keeps reconnecting.
    asio::io_context io;
    tcp::acceptor probe(io, {asio::ip::make_address("127.0.0.1"), 0});
    const auto port = std::to_string(probe.local_endpoint().port());
    probe.close();

    ClientOptions o;
    o.host = "127.0.0.1";
    o.port = port;
    o.request_timeout_ms = 10000;
    Client client(o);
    client.start();
    auto queued = client.call("public/get_time", {});
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    const auto start = std::chrono::steady_clock::now();
    client.stop();
    CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(3));
    REQUIRE(queued.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    CHECK_EQ(queued.get().error->code, errc::shutting_down);
    auto after = client.call("public/get_time", {}).get();
    CHECK_EQ(after.error->code, errc::shutting_down);
}
