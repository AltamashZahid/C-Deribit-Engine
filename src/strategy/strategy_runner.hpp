#pragma once

#include <atomic>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <string_view>

#include <boost/json/value.hpp>

#include "deribit/client.hpp"
#include "deribit/order_book.hpp"
#include "strategy/strategy.hpp"

namespace de::strategy {

// Hosts at most one active Strategy and routes engine events to it.
//
// The active strategy is owned by, and only ever touched from, the Deribit I/O thread:
// enable()/disable()/status() post a task there and hand back a future. So the event
// entry points need no lock and no atomic - just a null check when nothing is enabled.
//
// Lifetime: construct after the Client, and stop the Client before destroying the
// runner (the Client's handlers call into it).
class StrategyRunner {
public:
    explicit StrategyRunner(deribit::Client& client) : client_(client), ctx_(client, *this) {}
    StrategyRunner(const StrategyRunner&) = delete;
    StrategyRunner& operator=(const StrategyRunner&) = delete;

    // ---- control: any thread ---------------------------------------------------------
    // Stops the current strategy (if any), then starts `s`. The future yields true once
    // on_start() has returned, false if on_start() threw or the client is stopped.
    std::future<bool> enable(std::shared_ptr<Strategy> s);
    // Stops the current strategy. Yields true if one was running.
    std::future<bool> disable();
    // "<name>: <status()>" or empty if none is enabled.
    std::future<std::string> status();

    // Cheap, possibly stale view for other threads.
    bool active() const noexcept { return active_.load(std::memory_order_acquire); }
    std::uint64_t errors() const noexcept { return errors_.load(std::memory_order_relaxed); }

    // ---- events: I/O thread only -------------------------------------------------------
    void on_book(const OrderBook& book, std::int64_t recv_ns);
    // Routes user.orders.* to on_order_update and user.trades.* to on_trade, one call per
    // order/trade (Deribit sends a single object or an array). Other channels are ignored.
    void on_notification(std::string_view channel, const boost::json::value& data, std::int64_t recv_ns);
    void on_timer(std::int64_t now_ns);

private:
    friend class StrategyContext;
    template <class F>
    void deliver(std::int64_t event_ns, F&& f);
    bool start(std::shared_ptr<Strategy> s);
    bool stop_current();

    deribit::Client& client_;
    StrategyContext ctx_;
    // I/O thread only. A strategy stopped from inside one of its own callbacks (it threw)
    // is parked in retired_ until the outermost callback has returned.
    std::shared_ptr<Strategy> current_, retired_;
    int depth_ = 0;
    std::atomic<bool> active_{false};
    std::atomic<std::uint64_t> errors_{0};
};

}  // namespace de::strategy
