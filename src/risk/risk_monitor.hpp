#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <boost/json/array.hpp>
#include <boost/json/object.hpp>
#include <boost/json/value.hpp>

namespace de::deribit {
class Client;
}

namespace de::risk {

enum class Level : int { Ok = 0, Warning = 1, Critical = 2 };
std::string_view to_string(Level level) noexcept;

// Thresholds are fractions (0.5 = 50%). A rule goes Warning at `*_warn` and Critical at
// `*_critical`; it only drops back to Ok once the value is `hysteresis` (relative) back
// inside the warning threshold, so a value hovering at the line doesn't flood alerts.
struct RiskLimits {
    // Maintenance margin / equity per currency. Deribit liquidates at 100%.
    double margin_warn = 0.50;
    double margin_critical = 0.80;
    // Equity below the highest equity seen this session, per currency.
    double drawdown_warn = 0.05;
    double drawdown_critical = 0.10;
    // |mark price - estimated liquidation price| / mark price, per position. Lower is worse.
    double liquidation_warn = 0.10;
    double liquidation_critical = 0.05;
    // While a rule stays Warning/Critical, repeat its alert this often (0 = never).
    std::int64_t repeat_ms = 5 * 60 * 1000;
    double hysteresis = 0.10;
};

struct Alert {
    Level level = Level::Ok;
    Level previous = Level::Ok;
    std::string rule;     // margin | drawdown | liquidation | test
    std::string subject;  // currency (margin, drawdown) or instrument (liquidation)
    double value = 0;     // the measured fraction
    double threshold = 0; // the threshold that was crossed (warn threshold when recovering)
    std::string message;  // one human-readable line
    std::int64_t wall_ms = 0;
    bool repeat = false;  // reminder for a rule that is still in breach

    bool recovered() const noexcept { return level == Level::Ok; }
};

// {"type":"alert","level":...,"rule":...,"subject":...,"value":...,"threshold":...,
//  "previous":...,"repeat":...,"time_ms":...,"text":...}. "text" is the message, so the JSON
// can be posted unchanged to webhooks that display a "text" field (e.g. Slack).
std::string to_json(const Alert& alert);

struct RuleState {
    std::string rule, subject;
    Level level = Level::Ok;
    double value = 0;
    std::int64_t age_ms = 0;  // since the last update of this value
};

// Watches the account for conditions that can turn into a large loss, and reports every
// change of severity through the alert handler.
//
// Inputs (see attach()): user.portfolio.<currency> notifications give equity and margin in
// real time; private/get_positions is polled for each position's mark and estimated
// liquidation price, which move with the market without any notification.
//
// Thread-safety: all methods may be called from any thread (one internal mutex; the inputs
// arrive a few times per second, never on the market-data hot path). The handler is called
// after the mutex is released, on the thread that delivered the input, and must not block:
// hand the alert to a Notifier.
class RiskMonitor {
public:
    using AlertHandler = std::function<void(const Alert&)>;

    RiskMonitor(RiskLimits limits, AlertHandler on_alert);

    // ---- inputs ---------------------------------------------------------------------------
    // One user.portfolio.* object (or a get_account_summary result).
    void on_portfolio(const boost::json::object& portfolio, std::int64_t now_ns);
    // The full get_positions result for `currency`. Positions that disappeared or have size 0
    // are treated as closed, which clears their liquidation alert.
    void on_positions(std::string_view currency, const boost::json::array& positions, std::int64_t now_ns);
    // Client notification entry point: handles user.portfolio.*, ignores everything else.
    void on_notification(std::string_view channel, const boost::json::value& data, std::int64_t now_ns);

    // ---- client wiring ----------------------------------------------------------------------
    // user.portfolio.<ccy> for each currency (subscribe to these; they need credentials).
    static std::vector<std::string> channels(const std::vector<std::string>& currencies);
    // Call from the client's timer on its I/O thread: every `poll_ms`, requests positions for
    // each currency (only while authenticated). Replies arrive on the I/O thread.
    // The monitor must outlive the client's I/O thread.
    void poll(deribit::Client& client, const std::vector<std::string>& currencies, std::int64_t poll_ms,
              std::int64_t now_ns);

    // ---- control ----------------------------------------------------------------------------
    std::vector<RuleState> status(std::int64_t now_ns) const;
    Level worst() const;
    RiskLimits limits() const;
    // Applies to the next input; current levels are kept until then.
    void set_limits(const RiskLimits& limits);
    // Sends a Warning with rule "test" through the handler, so the notification path can be
    // checked end to end without a real loss.
    void send_test_alert(std::int64_t now_ns);
    // Forgets the session peak equity (e.g. after a withdrawal, which would otherwise look
    // like a drawdown). The next portfolio update becomes the new peak.
    void reset_peaks();

    std::uint64_t alerts_sent() const;

private:
    struct Rule {
        Level level = Level::Ok;
        double value = 0;
        std::int64_t updated_ns = 0;
        std::int64_t notified_ns = 0;
        std::string currency;  // liquidation rules: which positions poll owns it
    };
    using Key = std::tuple<std::string, std::string>;  // (rule, subject)

    // Updates one rule with a new value and appends an alert if it changed level (or is due
    // a reminder). higher_is_worse: margin and drawdown; liquidation distance is the reverse.
    void evaluate(const std::string& rule, const std::string& subject, double value, double warn, double critical,
                  bool higher_is_worse, std::int64_t now_ns, std::vector<Alert>& out, const std::string& currency,
                  const std::string& detail);
    void clear(std::map<Key, Rule>::iterator it, const std::string& why, std::int64_t now_ns, std::vector<Alert>& out);
    void emit(std::vector<Alert>& alerts);

    AlertHandler on_alert_;
    mutable std::mutex mu_;
    RiskLimits limits_;
    std::map<Key, Rule> rules_;
    std::map<std::string, double> peak_equity_;
    std::int64_t next_poll_ns_ = 0;
    std::uint64_t alerts_sent_ = 0;
};

}  // namespace de::risk
