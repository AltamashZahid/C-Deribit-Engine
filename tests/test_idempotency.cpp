// Idempotent orders (OrderRequest::idempotency_key) against the fake TLS Deribit server.
// A small fake "matching engine" records which orders it accepted, by label, so each test
// can check the one property that matters: an order with a given key is placed at most once.

#include <algorithm>
#include <chrono>
#include <map>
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

namespace {

struct Exchange {
    std::mutex mu;
    std::map<std::string, json::object> accepted;  // by label: orders that reached the book
    std::vector<json::object> buys;                // params of every private/buy received
    int lookups = 0;
    int next_id = 1;

    void record(const json::object& req) {
        std::lock_guard lock(mu);
        buys.push_back(req.at("params").as_object());
    }
    json::object accept(const json::object& req) {
        std::lock_guard lock(mu);
        const auto& p = req.at("params").as_object();
        json::object o{{"order_id", "ord-" + std::to_string(next_id++)}, {"order_state", "open"},
                       {"label", p.at("label")}, {"instrument_name", p.at("instrument_name")},
                       {"amount", p.at("amount")}, {"price", p.at("price")}, {"direction", "buy"}};
        accepted[std::string(p.at("label").as_string())] = o;
        return o;
    }
    std::size_t buy_count() {
        std::lock_guard lock(mu);
        return buys.size();
    }
    std::size_t accepted_count() {
        std::lock_guard lock(mu);
        return accepted.size();
    }
    std::vector<json::object> buy_params() {
        std::lock_guard lock(mu);
        return buys;
    }
    int lookup_count() {
        std::lock_guard lock(mu);
        return lookups;
    }
    // private/get_order_state_by_label: every accepted order with that label.
    bool serve_lookup(FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (m != "private/get_order_state_by_label") return false;
        json::array out;
        {
            std::lock_guard lock(mu);
            ++lookups;
            const std::string label(req.at("params").at("label").as_string());
            if (auto it = accepted.find(label); it != accepted.end()) out.push_back(it->second);
        }
        c.result(req, std::move(out));
        return true;
    }
};

json::value ack(const json::object& order) { return {{"order", order}, {"trades", json::array{}}}; }

ClientOptions fast_options(const FakeDeribit& server) {
    auto o = options_for(server, true);
    o.order_valid_ms = 300;   // the exchange would refuse to start these orders after 300 ms
    o.clock_margin_ms = 100;  // fake server shares our clock
    return o;
}

OrderRequest keyed(const std::string& key, double amount = 10) {
    OrderRequest o;
    o.instrument = "BTC-PERPETUAL";
    o.amount = amount;
    o.price = 50000;
    o.post_only = true;
    o.idempotency_key = key;
    return o;
}

std::string order_id(const RpcResult& r) { return std::string(r.result.at("order").at("order_id").as_string()); }

}  // namespace

TEST(idempotent_resubmit_returns_placed_order_without_sending) {
    Exchange ex;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m) || ex.serve_lookup(c, req, m)) return;
        if (m == "private/buy") {
            ex.record(req);
            c.result(req, ack(ex.accept(req)));
        }
    });
    Client client(fast_options(server));
    client.start();
    const auto o = keyed("k-resubmit");
    auto r1 = client.place_order(o).get();
    REQUIRE(r1.ok());
    CHECK(!r1.replayed);
    auto r2 = client.place_order(o).get();
    REQUIRE(r2.ok());
    CHECK(r2.replayed);
    CHECK_EQ(order_id(r2), order_id(r1));
    CHECK_EQ(ex.buy_count(), 1u);
    CHECK_EQ(client.stats().idem_replays.load(), 1u);

    // On the wire: the key is the label, and valid_until bounds when it may execute.
    const auto p = ex.buy_params().at(0);
    CHECK_EQ(std::string(p.at("label").as_string()), std::string("k-resubmit"));
    CHECK(p.contains("valid_until") && p.at("valid_until").to_number<std::int64_t>() > 0);

    const auto entries = client.idempotency_entries().get();
    REQUIRE(entries.size() == 1u);
    CHECK_EQ(entries[0].state, std::string("placed"));
    CHECK_EQ(entries[0].order_id, order_id(r1));
    client.stop();
}

TEST(idempotent_concurrent_duplicates_share_one_order) {
    Exchange ex;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m) || ex.serve_lookup(c, req, m)) return;
        if (m == "private/buy") {
            ex.record(req);
            std::this_thread::sleep_for(std::chrono::milliseconds(200));  // both submits arrive meanwhile
            c.result(req, ack(ex.accept(req)));
        }
    });
    Client client(fast_options(server));
    client.start();
    const auto o = keyed("k-concurrent");
    auto f1 = client.place_order(o);
    auto f2 = client.place_order(o);
    auto r1 = f1.get();
    auto r2 = f2.get();
    REQUIRE(r1.ok() && r2.ok());
    CHECK_EQ(order_id(r1), order_id(r2));
    CHECK(r1.replayed != r2.replayed);  // one placed it, the other shared the result
    CHECK_EQ(ex.buy_count(), 1u);
    client.stop();
}

TEST(idempotent_exchange_rejection_frees_the_key) {
    Exchange ex;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m) || ex.serve_lookup(c, req, m)) return;
        if (m == "private/buy") {
            ex.record(req);
            if (ex.buy_count() == 1) c.error(req, 10009, "not_enough_funds");  // definitely not placed
            else c.result(req, ack(ex.accept(req)));
        }
    });
    Client client(fast_options(server));
    client.start();
    const auto o = keyed("k-rejected");
    auto r1 = client.place_order(o).get();
    REQUIRE(!r1.ok());
    CHECK_EQ(r1.error->code, 10009);
    auto r2 = client.place_order(o).get();  // same key, sent again: the first never existed
    REQUIRE(r2.ok());
    CHECK(!r2.replayed);
    CHECK_EQ(ex.buy_count(), 2u);
    CHECK_EQ(ex.accepted_count(), 1u);
    client.stop();
}

TEST(idempotent_key_reused_for_a_different_order_is_refused) {
    Exchange ex;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m) || ex.serve_lookup(c, req, m)) return;
        if (m == "private/buy") {
            ex.record(req);
            c.result(req, ack(ex.accept(req)));
        }
    });
    Client client(fast_options(server));
    client.start();
    REQUIRE(client.place_order(keyed("k-reuse", 10)).get().ok());
    auto r = client.place_order(keyed("k-reuse", 20)).get();
    REQUIRE(!r.ok());
    CHECK_EQ(r.error->code, errc::invalid_request);
    CHECK_EQ(ex.buy_count(), 1u);
    client.stop();
}

TEST(idempotent_bad_keys_are_rejected_before_sending) {
    Client client(ClientOptions{});  // never started: validation happens before any I/O
    const auto code = [&](OrderRequest o) {
        auto r = client.place_order(o).get();
        return r.ok() ? 0 : r.error->code;
    };
    CHECK_EQ(code(keyed("has space")), errc::invalid_request);
    CHECK_EQ(code(keyed(std::string(65, 'k'))), errc::invalid_request);
    auto with_label = keyed("k-label");
    with_label.label = "group";
    CHECK_EQ(code(with_label), errc::invalid_request);
}

TEST(idempotent_order_whose_ack_was_lost_is_found_not_resent) {
    Exchange ex;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m) || ex.serve_lookup(c, req, m)) return;
        if (m == "private/buy") {
            ex.record(req);
            ex.accept(req);  // the order reaches the book...
            c.drop = true;   // ...but the connection dies before the ack
        }
    });
    Client client(fast_options(server));
    client.start();
    const auto o = keyed("k-lost-ack");
    auto r1 = client.place_order(o).get();
    REQUIRE(!r1.ok());
    CHECK_EQ(r1.error->code, errc::disconnected);
    CHECK(r1.error->message.find("same idempotency key") != std::string::npos);

    // Without anyone resubmitting, the engine reconnects, waits out valid_until and finds it.
    REQUIRE(wait_until([&] {
        const auto e = client.idempotency_entries().get();
        return e.size() == 1 && e[0].state == "placed";
    }));
    auto r2 = client.place_order(o).get();
    REQUIRE(r2.ok());
    CHECK(r2.replayed);
    CHECK_EQ(order_id(r2), std::string("ord-1"));
    CHECK_EQ(ex.buy_count(), 1u);  // never sent twice
    CHECK(ex.lookup_count() >= 1);
    CHECK(client.stats().idem_lookups.load() >= 1u);
    client.stop();
}

TEST(idempotent_order_lost_before_the_exchange_is_resent_after_valid_until) {
    Exchange ex;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m) || ex.serve_lookup(c, req, m)) return;
        if (m == "private/buy") {
            ex.record(req);
            if (ex.buy_count() == 1) {
                c.drop = true;  // lost on the way: the matching engine never saw it
                return;
            }
            c.result(req, ack(ex.accept(req)));
        }
    });
    Client client(fast_options(server));
    client.start();
    const auto o = keyed("k-lost-order");
    auto r1 = client.place_order(o).get();
    REQUIRE(!r1.ok());
    CHECK_EQ(r1.error->code, errc::disconnected);

    // Resubmitted at once: held until valid_until has passed and the lookup finds nothing,
    // then sent again.
    auto r2 = client.place_order(o).get();
    REQUIRE(r2.ok());
    CHECK(!r2.replayed);
    CHECK_EQ(ex.buy_count(), 2u);
    CHECK_EQ(ex.accepted_count(), 1u);  // placed exactly once
    const auto log = server.log();
    const auto lookup = std::find(log.begin(), log.end(), "2:private/get_order_state_by_label");
    const auto resend = std::find(log.begin(), log.end(), "2:private/buy");
    CHECK(lookup != log.end() && resend != log.end() && lookup < resend);
    const auto buys = ex.buy_params();
    CHECK(buys[1].at("valid_until").to_number<std::int64_t>() > buys[0].at("valid_until").to_number<std::int64_t>());
    client.stop();
}

TEST(idempotent_timed_out_order_is_found_on_resubmit) {
    Exchange ex;
    FakeDeribit server([&](FakeDeribit::Conn& c, const json::object& req, const std::string& m) {
        if (housekeeping(c, req, m) || ex.serve_lookup(c, req, m)) return;
        if (m == "private/buy") {
            ex.record(req);
            ex.accept(req);  // placed, but the reply never comes
        }
    });
    auto opts = fast_options(server);
    opts.request_timeout_ms = 400;
    Client client(opts);
    client.start();
    const auto o = keyed("k-timeout");
    auto r1 = client.place_order(o).get();
    REQUIRE(!r1.ok());
    CHECK_EQ(r1.error->code, errc::timeout);
    auto r2 = client.place_order(o).get();  // waits for the lookup instead of sending
    REQUIRE(r2.ok());
    CHECK(r2.replayed);
    CHECK_EQ(order_id(r2), std::string("ord-1"));
    CHECK_EQ(ex.buy_count(), 1u);
    client.stop();
}

TEST(idempotency_keys_are_unique_and_valid) {
    const auto a = Client::make_idempotency_key();
    const auto b = Client::make_idempotency_key();
    CHECK(a != b);
    CHECK(a.starts_with("de-"));
    const auto c = Client::make_idempotency_key(std::string(100, 'p'));  // long prefix is truncated
    CHECK(c.size() <= 64u);
    for (const auto& k : {a, b, c})
        CHECK(std::all_of(k.begin(), k.end(), [](unsigned char ch) { return ch > ' ' && ch < 0x7f; }));
}
