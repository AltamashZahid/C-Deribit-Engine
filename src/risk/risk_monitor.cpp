#include "risk/risk_monitor.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <format>
#include <set>
#include <utility>

#include <boost/json.hpp>

#include "common/logger.hpp"
#include "common/time.hpp"
#include "deribit/client.hpp"

namespace de::risk {

namespace json = boost::json;

namespace {

std::int64_t wall_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::string upper(std::string_view s) {
    std::string out(s);
    for (auto& c : out) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    return out;
}

std::string lower(std::string_view s) {
    std::string out(s);
    for (auto& c : out) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return out;
}

// Number field, or `fallback` when missing, null or not a number.
double number(const json::object& o, std::string_view key, double fallback = 0) {
    const auto* v = o.if_contains(key);
    if (!v || !v->is_number()) return fallback;
    return v->to_number<double>();
}

std::string pct(double fraction) { return std::format("{:.1f}%", fraction * 100); }

}  // namespace

std::string_view to_string(Level level) noexcept {
    switch (level) {
        case Level::Ok: return "ok";
        case Level::Warning: return "warning";
        case Level::Critical: return "critical";
    }
    return "?";
}

std::string to_json(const Alert& a) {
    json::object o;
    o["type"] = "alert";
    o["level"] = to_string(a.level);
    o["previous"] = to_string(a.previous);
    o["rule"] = a.rule;
    o["subject"] = a.subject;
    o["value"] = a.value;
    o["threshold"] = a.threshold;
    o["repeat"] = a.repeat;
    o["time_ms"] = a.wall_ms;
    o["text"] = a.message;
    return json::serialize(o);
}

RiskMonitor::RiskMonitor(RiskLimits limits, AlertHandler on_alert)
    : on_alert_(std::move(on_alert)), limits_(limits) {}

void RiskMonitor::evaluate(const std::string& rule, const std::string& subject, double value, double warn,
                           double critical, bool higher_is_worse, std::int64_t now_ns, std::vector<Alert>& out,
                           const std::string& currency, const std::string& detail) {
    const double h = std::clamp(limits_.hysteresis, 0.0, 0.9);
    auto at_or_past = [&](double t) { return higher_is_worse ? value >= t : value <= t; };
    // Clearly back inside threshold t (by the hysteresis band).
    auto inside = [&](double t) { return higher_is_worse ? value < t * (1 - h) : value > t * (1 + h); };

    Level level = at_or_past(critical) ? Level::Critical : at_or_past(warn) ? Level::Warning : Level::Ok;
    auto& r = rules_[{rule, subject}];
    if (level < r.level) {  // improving: only step down once clearly past the line
        if (r.level == Level::Critical && !inside(critical)) level = Level::Critical;
        else if (level == Level::Ok && !inside(warn)) level = Level::Warning;
    }
    r.value = value;
    r.updated_ns = now_ns;
    if (!currency.empty()) r.currency = currency;

    const bool changed = level != r.level;
    const bool reminder = !changed && level != Level::Ok && limits_.repeat_ms > 0 &&
                          now_ns - r.notified_ns >= ms_to_ns(limits_.repeat_ms);
    if (!changed && !reminder) return;

    Alert a;
    a.level = level;
    a.previous = r.level;
    a.rule = rule;
    a.subject = subject;
    a.value = value;
    a.repeat = reminder;
    a.wall_ms = wall_ms();
    if (level == Level::Ok) {
        a.threshold = warn;
        a.message = std::format("{} back to normal: {} (was {})", rule, detail, to_string(r.level));
    } else {
        a.threshold = level == Level::Critical ? critical : warn;
        a.message = std::format("{}{} [{} at {}]", reminder ? "still: " : "", detail, to_string(level), pct(a.threshold));
    }
    r.level = level;
    r.notified_ns = now_ns;
    out.push_back(std::move(a));
}

void RiskMonitor::clear(std::map<Key, Rule>::iterator it, const std::string& why, std::int64_t now_ns,
                        std::vector<Alert>& out) {
    if (it->second.level != Level::Ok) {
        Alert a;
        a.level = Level::Ok;
        a.previous = it->second.level;
        a.rule = std::get<0>(it->first);
        a.subject = std::get<1>(it->first);
        a.wall_ms = wall_ms();
        a.message = std::format("{} {} cleared: {} (was {})", a.subject, a.rule, why, to_string(a.previous));
        out.push_back(std::move(a));
    }
    (void)now_ns;
    rules_.erase(it);
}

void RiskMonitor::on_portfolio(const json::object& p, std::int64_t now_ns) {
    const auto* ccy = p.if_contains("currency");
    if (!ccy || !ccy->is_string()) return;
    const std::string currency = upper(ccy->get_string());
    const double equity = number(p, "equity");
    const double mm = number(p, "maintenance_margin");

    std::vector<Alert> alerts;
    {
        std::lock_guard lock(mu_);
        if (equity == 0 && mm == 0 && !rules_.contains({"margin", currency})) return;  // empty wallet

        // Margin usage. Equity at or below zero with margin in use is as bad as it gets.
        const double usage = equity > 0 ? mm / equity : (mm > 0 ? 10.0 : 0.0);
        evaluate("margin", currency, usage, limits_.margin_warn, limits_.margin_critical, true, now_ns, alerts, {},
                 std::format("{} margin usage {} (maintenance margin {:.6g} of equity {:.6g})", currency, pct(usage), mm,
                             equity));

        // Drawdown from the session's peak equity.
        auto& peak = peak_equity_[currency];
        if (equity > peak) peak = equity;
        if (peak > 0) {
            const double dd = std::max(0.0, (peak - equity) / peak);
            evaluate("drawdown", currency, dd, limits_.drawdown_warn, limits_.drawdown_critical, true, now_ns, alerts,
                     {}, std::format("{} equity down {} from session peak {:.6g} to {:.6g}", currency, pct(dd), peak, equity));
        }
    }
    emit(alerts);
}

void RiskMonitor::on_positions(std::string_view currency_in, const json::array& positions, std::int64_t now_ns) {
    const std::string currency = upper(currency_in);
    std::vector<Alert> alerts;
    {
        std::lock_guard lock(mu_);
        std::set<std::string> open;
        for (const auto& v : positions) {
            if (!v.is_object()) continue;
            const auto& p = v.get_object();
            const auto* name = p.if_contains("instrument_name");
            if (!name || !name->is_string()) continue;
            const std::string inst(name->get_string());
            const double size = number(p, "size");
            const double mark = number(p, "mark_price");
            const double liq = number(p, "estimated_liquidation_price");
            // No size: closed. No liquidation price (options, or a position that can't be
            // liquidated at any price): nothing to measure.
            if (size == 0 || mark <= 0 || liq <= 0) continue;
            open.insert(inst);
            const double distance = std::fabs(mark - liq) / mark;
            evaluate("liquidation", inst, distance, limits_.liquidation_warn, limits_.liquidation_critical, false, now_ns,
                     alerts, currency,
                     std::format("{} {} {:.6g}: mark {:.6g} is {} from estimated liquidation {:.6g}", inst,
                                 number(p, "size") > 0 ? "long" : "short", std::fabs(size), mark, pct(distance), liq));
        }
        // Positions of this currency that are gone (or lost their liquidation price).
        for (auto it = rules_.begin(); it != rules_.end();) {
            auto next = std::next(it);
            if (std::get<0>(it->first) == "liquidation" && it->second.currency == currency &&
                !open.contains(std::get<1>(it->first)))
                clear(it, "position closed", now_ns, alerts);
            it = next;
        }
    }
    emit(alerts);
}

void RiskMonitor::on_notification(std::string_view channel, const json::value& data, std::int64_t now_ns) {
    if (channel.starts_with("user.portfolio.") && data.is_object()) on_portfolio(data.get_object(), now_ns);
}

std::vector<std::string> RiskMonitor::channels(const std::vector<std::string>& currencies) {
    std::vector<std::string> out;
    for (const auto& c : currencies) out.push_back("user.portfolio." + lower(c));
    return out;
}

void RiskMonitor::poll(deribit::Client& client, const std::vector<std::string>& currencies, std::int64_t poll_ms,
                       std::int64_t now_ns) {
    if (!client.authenticated()) return;
    {
        std::lock_guard lock(mu_);
        if (now_ns < next_poll_ns_) return;
        next_poll_ns_ = now_ns + ms_to_ns(std::max<std::int64_t>(poll_ms, 100));
    }
    for (const auto& c : currencies) {
        const std::string currency = upper(c);
        client.call("private/get_positions", json::object{{"currency", currency}}, [this, currency](deribit::RpcResult r) {
            if (!r.ok()) {
                LOG_DEBUG("risk: get_positions {} failed: {}", currency, r.error->message);
                return;
            }
            if (r.result.is_array()) on_positions(currency, r.result.get_array(), de::now_ns());
        });
    }
}

std::vector<RuleState> RiskMonitor::status(std::int64_t now_ns) const {
    std::lock_guard lock(mu_);
    std::vector<RuleState> out;
    for (const auto& [key, r] : rules_)
        out.push_back({std::get<0>(key), std::get<1>(key), r.level, r.value, (now_ns - r.updated_ns) / 1'000'000});
    return out;
}

Level RiskMonitor::worst() const {
    std::lock_guard lock(mu_);
    Level w = Level::Ok;
    for (const auto& [key, r] : rules_) w = std::max(w, r.level);
    return w;
}

RiskLimits RiskMonitor::limits() const {
    std::lock_guard lock(mu_);
    return limits_;
}

void RiskMonitor::set_limits(const RiskLimits& limits) {
    std::lock_guard lock(mu_);
    limits_ = limits;
}

void RiskMonitor::reset_peaks() {
    std::lock_guard lock(mu_);
    peak_equity_.clear();
}

void RiskMonitor::send_test_alert(std::int64_t now_ns) {
    (void)now_ns;
    std::vector<Alert> alerts(1);
    auto& a = alerts[0];
    a.level = Level::Warning;
    a.rule = "test";
    a.subject = "engine";
    a.wall_ms = wall_ms();
    a.message = "test alert: the risk notification path works";
    emit(alerts);
}

std::uint64_t RiskMonitor::alerts_sent() const {
    std::lock_guard lock(mu_);
    return alerts_sent_;
}

void RiskMonitor::emit(std::vector<Alert>& alerts) {
    if (alerts.empty()) return;
    {
        std::lock_guard lock(mu_);
        alerts_sent_ += alerts.size();
    }
    if (on_alert_)
        for (const auto& a : alerts) on_alert_(a);
}

}  // namespace de::risk
