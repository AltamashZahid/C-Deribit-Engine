#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <boost/json/value.hpp>

#include "deribit/client.hpp"
#include "deribit/order_book.hpp"

namespace de::strategy {

// What a strategy may do to the outside world: send, cancel and modify orders.
//
// I/O thread only. Every method is non-blocking: the request is serialised and written
// inline (Client uses asio::dispatch, and we are already on its thread) and `cb` runs
// later, also on the I/O thread, when the response arrives.
//
// Requests are stamped with the receive time of the event being handled (event_ns()),
// so an order sent from on_book() lands in Client::tick_to_send_latency() exactly like
// "bench loop" orders do. Requests made from on_timer() or on_start() carry no origin
// and are not recorded there.
//
// Callbacks are only delivered while the strategy that made the request is still
// enabled: a response that arrives after it was stopped is dropped (reconcile by
// label in on_start if that matters). Requests from a stopped strategy are refused.
class StrategyRunner;

class StrategyContext {
public:
    StrategyContext(deribit::Client& client, StrategyRunner& runner) noexcept : client_(client), runner_(runner) {}
    StrategyContext(const StrategyContext&) = delete;
    StrategyContext& operator=(const StrategyContext&) = delete;

    void place_order(const deribit::OrderRequest& order, deribit::RpcCallback cb = {});
    void cancel(const std::string& order_id, deribit::RpcCallback cb = {});
    void edit(const std::string& order_id, double amount, double price, deribit::RpcCallback cb = {});
    void cancel_by_label(const std::string& label, deribit::RpcCallback cb = {});

    // Receive time (now_ns clock) of the market-data frame or notification currently being
    // handled; 0 inside on_timer / on_start / on_stop.
    std::int64_t event_ns() const noexcept { return event_ns_; }
    bool authenticated() const noexcept { return client_.authenticated(); }

private:
    friend class StrategyRunner;
    bool usable(const char* what) const;
    deribit::RpcCallback guard(deribit::RpcCallback cb);

    deribit::Client& client_;
    StrategyRunner& runner_;
    std::int64_t event_ns_ = 0;
    std::shared_ptr<bool> alive_;  // one per enable(); false once that strategy stopped
};

// A trading strategy plugged into the engine.
//
// Threading contract: every callback runs on the Deribit I/O thread, the same thread
// that parsed the frame and updated the book. Callbacks must not block (no futures'
// get(), no sleeping, no file or console I/O except through the async logger) and must
// not take locks: anything slow here delays every later market-data frame and order
// response. State that only the callbacks touch needs no synchronisation.
//
// JSON values passed to on_order_update / on_trade point into the frame arena and are
// only valid during the call. Copy what you keep.
//
// If a callback throws, the runner logs it and disables the strategy (calling on_stop).
class Strategy {
public:
    virtual ~Strategy() = default;

    virtual std::string_view name() const noexcept = 0;

    // Instruments whose books the strategy needs; the engine subscribes to them while it
    // is enabled. on_book() still sees every book the engine maintains, so filter there.
    virtual std::vector<std::string> instruments() const { return {}; }
    // Extra subscription channels (e.g. "user.orders.any.any.raw"). Private channels
    // need API credentials; without them they are skipped.
    virtual std::vector<std::string> channels() const { return {}; }

    // on_stop() is called exactly once for every on_start(), also when on_start() threw.
    // Requests sent from on_stop() (e.g. cancel_by_label) still go out.
    virtual void on_start() {}
    virtual void on_stop() {}

    virtual void on_book(const OrderBook& book, std::int64_t recv_ns) = 0;
    // One order object from a user.orders.* notification.
    virtual void on_order_update(const boost::json::value& order) { (void)order; }
    // One trade object from a user.trades.* notification.
    virtual void on_trade(const boost::json::value& trade) { (void)trade; }
    virtual void on_timer(std::int64_t now_ns) { (void)now_ns; }

    // One-line human-readable state for the CLI. Called on the I/O thread.
    virtual std::string status() const { return {}; }

protected:
    // Valid from on_start() until on_stop() returns.
    StrategyContext& ctx() const noexcept { return *ctx_; }

private:
    friend class StrategyRunner;
    StrategyContext* ctx_ = nullptr;
};

}  // namespace de::strategy
