#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "strategy/strategy.hpp"

namespace de::strategy {

// Example strategy: logs the best bid/ask of one instrument whenever it changes, plus
// every order update and trade on the account. Places nothing by default.
//
// With `probe` set it sends exactly one post-only buy, `probe_discount` below the best
// bid (rounded down to the tick), on the first book update after it starts - an order
// that rests and won't fill, sent from on_book so it shows up in tick-to-send. on_stop
// cancels it by label.
class TopOfBookLogger final : public Strategy {
public:
    struct Options {
        std::string instrument;
        bool probe = false;
        double probe_amount = 0;      // e.g. the instrument's min_trade_amount
        double tick_size = 0;         // required when probe is set
        double probe_discount = 0.01; // fraction below the best bid
        std::string label = "de-strategy";
        std::int64_t summary_every_ns = 10'000'000'000;  // periodic summary from on_timer
    };

    explicit TopOfBookLogger(Options o);

    std::string_view name() const noexcept override { return "toplog"; }
    std::vector<std::string> instruments() const override { return {opts_.instrument}; }
    std::vector<std::string> channels() const override;

    void on_start() override;
    void on_stop() override;
    void on_book(const OrderBook& book, std::int64_t recv_ns) override;
    void on_order_update(const boost::json::value& order) override;
    void on_trade(const boost::json::value& trade) override;
    void on_timer(std::int64_t now_ns) override;
    std::string status() const override;

    // Price the probe order would use for a given best bid (exposed for tests).
    static double probe_price(double best_bid, double discount, double tick);

private:
    Options opts_;
    std::optional<PriceLevel> last_bid_, last_ask_;
    std::uint64_t book_updates_ = 0, top_changes_ = 0, order_updates_ = 0, trades_ = 0;
    bool probe_sent_ = false;
    std::string probe_order_id_;
    std::int64_t next_summary_ns_ = 0;
};

}  // namespace de::strategy
