#include "strategy/strategy_runner.hpp"

#include <cassert>
#include <exception>
#include <utility>

#include <boost/json.hpp>

#include "common/logger.hpp"

namespace de::strategy {

namespace json = boost::json;

// ---- StrategyContext ------------------------------------------------------------------------

bool StrategyContext::usable(const char* what) const {
    assert(client_.on_io_thread() && "StrategyContext used off the Deribit I/O thread");
    if (alive_ && *alive_) return true;
    LOG_WARN("strategy {} refused: strategy is not running", what);
    return false;
}

// Runs `cb` only if the strategy that sent the request is still the running one, and
// treats an exception from it like one from any other callback.
deribit::RpcCallback StrategyContext::guard(deribit::RpcCallback cb) {
    if (!cb) return {};
    return [this, alive = alive_, cb = std::move(cb)](deribit::RpcResult r) mutable {
        if (!*alive) return;
        runner_.deliver(0, [&](Strategy&) { cb(std::move(r)); });
    };
}

void StrategyContext::place_order(const deribit::OrderRequest& order, deribit::RpcCallback cb) {
    if (!usable("place_order")) return;
    client_.place_order(order, guard(std::move(cb)), event_ns_);
}

void StrategyContext::cancel(const std::string& order_id, deribit::RpcCallback cb) {
    if (!usable("cancel")) return;
    client_.cancel(order_id, guard(std::move(cb)), event_ns_);
}

void StrategyContext::edit(const std::string& order_id, double amount, double price, deribit::RpcCallback cb) {
    if (!usable("edit")) return;
    client_.edit(order_id, amount, price, guard(std::move(cb)), event_ns_);
}

void StrategyContext::cancel_by_label(const std::string& label, deribit::RpcCallback cb) {
    if (!usable("cancel_by_label")) return;
    client_.call("private/cancel_by_label", {{"label", label}}, guard(std::move(cb)), event_ns_);
}

// ---- StrategyRunner: event delivery (I/O thread) ----------------------------------------------

template <class F>
void StrategyRunner::deliver(std::int64_t event_ns, F&& f) {
    if (!current_) return;
    Strategy& s = *current_;
    // Save/restore rather than reset: a request made inside a callback can complete inline
    // (e.g. it fails fast) and re-enter deliver() for its own callback.
    const auto outer_event = ctx_.event_ns_;
    ctx_.event_ns_ = event_ns;
    ++depth_;
    try {
        f(s);
    } catch (const std::exception& e) {
        errors_.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR("strategy {} threw: {}; disabling it", s.name(), e.what());
        stop_current();
    } catch (...) {
        errors_.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR("strategy {} threw a non-std exception; disabling it", s.name());
        stop_current();
    }
    --depth_;
    ctx_.event_ns_ = outer_event;
    if (depth_ == 0) retired_.reset();
}

void StrategyRunner::on_book(const OrderBook& book, std::int64_t recv_ns) {
    if (!current_) return;
    deliver(recv_ns, [&](Strategy& s) { s.on_book(book, recv_ns); });
}

void StrategyRunner::on_notification(std::string_view channel, const json::value& data, std::int64_t recv_ns) {
    if (!current_) return;
    const bool orders = channel.starts_with("user.orders.");
    if (!orders && !channel.starts_with("user.trades.")) return;
    deliver(recv_ns, [&](Strategy& s) {
        const auto one = [&](const json::value& v) {
            if (orders) s.on_order_update(v);
            else s.on_trade(v);
        };
        if (data.is_array()) {
            for (const auto& v : data.get_array()) {
                if (current_.get() != &s) return;  // disabled by an earlier element
                one(v);
            }
        } else {
            one(data);
        }
    });
}

void StrategyRunner::on_timer(std::int64_t now_ns) {
    if (!current_) return;
    deliver(0, [&](Strategy& s) { s.on_timer(now_ns); });
}

// ---- StrategyRunner: lifecycle (I/O thread) ---------------------------------------------------

bool StrategyRunner::stop_current() {
    if (!current_) return false;
    retired_ = std::move(current_);  // current_ is now null: no more events reach it
    active_.store(false, std::memory_order_release);
    const auto outer_event = ctx_.event_ns_;
    ctx_.event_ns_ = 0;
    try {
        retired_->on_stop();  // ctx is still usable here, so it can cancel its orders
    } catch (const std::exception& e) {
        errors_.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR("strategy {} on_stop threw: {}", retired_->name(), e.what());
    } catch (...) {
        errors_.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR("strategy {} on_stop threw a non-std exception", retired_->name());
    }
    ctx_.event_ns_ = outer_event;
    if (ctx_.alive_) *ctx_.alive_ = false;  // late responses and further requests are dropped
    LOG_INFO("strategy {} stopped", retired_->name());
    retired_->ctx_ = nullptr;
    if (depth_ == 0) retired_.reset();
    return true;
}

bool StrategyRunner::start(std::shared_ptr<Strategy> s) {
    stop_current();
    ctx_.alive_ = std::make_shared<bool>(true);
    s->ctx_ = &ctx_;
    current_ = std::move(s);
    active_.store(true, std::memory_order_release);
    LOG_INFO("strategy {} starting", current_->name());
    Strategy* const started = current_.get();
    deliver(0, [](Strategy& st) { st.on_start(); });
    return current_.get() == started;  // false if on_start threw (deliver stopped it)
}

// ---- StrategyRunner: control (any thread) -----------------------------------------------------

std::future<bool> StrategyRunner::enable(std::shared_ptr<Strategy> s) {
    auto done = std::make_shared<std::promise<bool>>();
    auto f = done->get_future();
    if (!s) {
        done->set_value(false);
        return f;
    }
    if (!client_.post([this, s = std::move(s), done]() mutable { done->set_value(start(std::move(s))); }))
        done->set_value(false);
    return f;
}

std::future<bool> StrategyRunner::disable() {
    auto done = std::make_shared<std::promise<bool>>();
    auto f = done->get_future();
    if (!client_.post([this, done] { done->set_value(stop_current()); })) done->set_value(false);
    return f;
}

std::future<std::string> StrategyRunner::status() {
    auto done = std::make_shared<std::promise<std::string>>();
    auto f = done->get_future();
    const bool posted = client_.post([this, done] {
        std::string out;
        if (current_) {
            out = std::string(current_->name());
            try {
                if (auto st = current_->status(); !st.empty()) out += ": " + st;
            } catch (const std::exception& e) {
                out += std::string(": status() threw: ") + e.what();
            }
        }
        done->set_value(std::move(out));
    });
    if (!posted) done->set_value({});
    return f;
}

}  // namespace de::strategy
