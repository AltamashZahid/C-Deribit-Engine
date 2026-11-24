#include "strategy/top_of_book_logger.hpp"

#include <cmath>
#include <format>
#include <stdexcept>
#include <string_view>

#include <boost/json.hpp>

#include "common/logger.hpp"

namespace de::strategy {

namespace json = boost::json;

namespace {

std::string_view str_field(const json::value& v, std::string_view key) {
    if (!v.is_object()) return "-";
    const auto* f = v.get_object().if_contains(key);
    return f && f->is_string() ? std::string_view(f->get_string()) : std::string_view("-");
}

double num_field(const json::value& v, std::string_view key) {
    if (!v.is_object()) return 0;
    const auto* f = v.get_object().if_contains(key);
    return f && f->is_number() ? f->to_number<double>() : 0;
}

}  // namespace

TopOfBookLogger::TopOfBookLogger(Options o) : opts_(std::move(o)) {
    if (opts_.instrument.empty()) throw std::invalid_argument("toplog: instrument is required");
    if (opts_.probe && (opts_.tick_size <= 0 || opts_.probe_amount <= 0))
        throw std::invalid_argument("toplog: probe needs tick_size and probe_amount");
}

std::vector<std::string> TopOfBookLogger::channels() const {
    return {"user.orders." + opts_.instrument + ".raw", "user.trades." + opts_.instrument + ".raw"};
}

double TopOfBookLogger::probe_price(double best_bid, double discount, double tick) {
    if (best_bid <= 0 || tick <= 0) return 0;
    double p = std::floor(best_bid * (1 - discount) / tick) * tick;
    if (p >= best_bid) p = best_bid - tick;
    return p > 0 ? p : 0;
}

void TopOfBookLogger::on_start() {
    LOG_INFO("toplog: watching {}{}", opts_.instrument, opts_.probe ? " (probe order enabled)" : "");
}

void TopOfBookLogger::on_stop() {
    if (probe_sent_) ctx().cancel_by_label(opts_.label);
    LOG_INFO("toplog: stopped after {} book updates, {} top changes, {} order updates, {} trades", book_updates_,
             top_changes_, order_updates_, trades_);
}

void TopOfBookLogger::on_book(const OrderBook& book, std::int64_t recv_ns) {
    (void)recv_ns;  // ctx() stamps requests with it already
    if (book.instrument() != opts_.instrument) return;
    ++book_updates_;
    const auto bid = book.best_bid();
    const auto ask = book.best_ask();
    if (bid != last_bid_ || ask != last_ask_) {
        ++top_changes_;
        last_bid_ = bid;
        last_ask_ = ask;
        LOG_INFO("toplog: {} bid {} x {} | ask {} x {}", opts_.instrument, bid ? bid->price : 0.0, bid ? bid->amount : 0.0,
                 ask ? ask->price : 0.0, ask ? ask->amount : 0.0);
    }

    if (!opts_.probe || probe_sent_ || !bid) return;
    const double price = probe_price(bid->price, opts_.probe_discount, opts_.tick_size);
    if (price <= 0) return;
    deribit::OrderRequest o;
    o.instrument = opts_.instrument;
    o.side = deribit::OrderSide::Buy;
    o.amount = opts_.probe_amount;
    o.price = price;
    o.post_only = true;
    o.label = opts_.label;
    probe_sent_ = true;
    ctx().place_order(o, [this](deribit::RpcResult r) {
        if (!r.ok()) {
            LOG_WARN("toplog: probe order rejected: {} {}", r.error->code, r.error->message);
            return;
        }
        const auto* order = r.result.is_object() ? r.result.get_object().if_contains("order") : nullptr;
        if (order) probe_order_id_ = std::string(str_field(*order, "order_id"));
        LOG_INFO("toplog: probe order {} acknowledged in {} us", probe_order_id_, r.latency_ns / 1000);
    });
}

void TopOfBookLogger::on_order_update(const json::value& order) {
    ++order_updates_;
    LOG_INFO("toplog: order {} {} {} {} @ {} filled {}/{}", str_field(order, "order_id"), str_field(order, "order_state"),
             str_field(order, "direction"), str_field(order, "instrument_name"), num_field(order, "price"),
             num_field(order, "filled_amount"), num_field(order, "amount"));
}

void TopOfBookLogger::on_trade(const json::value& trade) {
    ++trades_;
    LOG_INFO("toplog: trade {} {} {} {} @ {} (order {})", str_field(trade, "trade_id"), str_field(trade, "direction"),
             num_field(trade, "amount"), str_field(trade, "instrument_name"), num_field(trade, "price"),
             str_field(trade, "order_id"));
}

void TopOfBookLogger::on_timer(std::int64_t now_ns) {
    if (opts_.summary_every_ns <= 0) return;
    if (next_summary_ns_ == 0) next_summary_ns_ = now_ns + opts_.summary_every_ns;
    if (now_ns < next_summary_ns_) return;
    next_summary_ns_ = now_ns + opts_.summary_every_ns;
    LOG_INFO("toplog: {}", status());
}

std::string TopOfBookLogger::status() const {
    const auto lvl = [](const std::optional<PriceLevel>& l) {
        return l ? std::format("{} x {}", l->price, l->amount) : std::string("-");
    };
    return std::format("{} bid {} | ask {} | book_updates={} top_changes={} order_updates={} trades={} probe={}",
                       opts_.instrument, lvl(last_bid_), lvl(last_ask_), book_updates_, top_changes_, order_updates_,
                       trades_, !opts_.probe ? "off" : probe_order_id_.empty() ? (probe_sent_ ? "sent" : "pending")
                                                                                : probe_order_id_.c_str());
}

}  // namespace de::strategy
