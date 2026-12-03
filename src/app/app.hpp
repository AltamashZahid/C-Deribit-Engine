#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "common/config.hpp"
#include "common/latency_histogram.hpp"
#include "deribit/client.hpp"
#include "deribit/order_book.hpp"
#include "recorder/recorder.hpp"
#include "risk/notifier.hpp"
#include "risk/risk_monitor.hpp"
#include "server/md_server.hpp"
#include "strategy/strategy_runner.hpp"

namespace de {

struct TopOfBook {
    std::vector<PriceLevel> bids, asks;
    std::int64_t change_id = 0;
    std::int64_t exch_ts_ms = 0;
};

// State for "bench loop": on the next book update the I/O thread fires a pre-built order
// and the ack time is measured from the moment that update arrived.
struct LoopBench {
    std::atomic<bool> armed{false};
    std::string instrument;
    deribit::OrderRequest order;
    std::mutex mu;
    std::shared_ptr<std::promise<deribit::RpcResult>> current;
    LatencyHistogram tick_to_ack;
};

struct App {
    Config cfg;
    std::size_t depth = 10;
    // Risk alerts. Declared before `client` so they outlive it: the client's I/O thread
    // feeds the monitor, and the monitor hands alerts to the notifier's thread.
    std::unique_ptr<risk::Notifier> notifier;
    std::unique_ptr<risk::RiskMonitor> risk;   // null when RISK_ENABLED=false
    std::vector<std::string> risk_currencies;  // watched only with credentials
    bool risk_watching = false;
    // Tick recorder (--record). Declared before `client`: the client's I/O thread feeds it.
    std::unique_ptr<rec::Recorder> recorder;
    std::unique_ptr<deribit::Client> client;  // null in --synthetic mode
    // Pluggable strategy host, created with the client (so also null in --synthetic mode).
    // Declared after `client`: it must be destroyed first.
    std::unique_ptr<strategy::StrategyRunner> strategies;
    std::unique_ptr<MarketDataServer> server;

    // Subscriptions taken for the enabled strategy (CLI/main thread only).
    std::vector<std::string> strategy_books, strategy_channels;
    void stop_strategy();

    // Book subscriptions are reference-counted: the CLI and every server client can
    // each hold one, and Deribit is only unsubscribed when the last one goes away.
    std::mutex sub_mu;
    std::map<std::string, int> sub_refs;
    std::set<std::string> cli_subs;
    void acquire_book(const std::string& instrument);
    void release_book(const std::string& instrument);

    std::mutex top_mu;
    std::map<std::string, TopOfBook> tops;

    LoopBench loop;

    // Run on the Deribit I/O thread: every applied book update / every non-book notification.
    void on_book(const OrderBook& book, std::int64_t recv_ns);
    void on_notification(std::string_view channel, const boost::json::value& data, std::int64_t recv_ns);
    void print_stats();
};

// Interactive command loop on stdin. Returns when the user quits or stdin closes.
void run_cli(App& app);

}  // namespace de
