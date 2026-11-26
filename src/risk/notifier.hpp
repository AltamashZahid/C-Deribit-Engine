#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "risk/risk_monitor.hpp"

namespace de::risk {

// Delivers alerts to the user on its own thread, so a slow sink (a terminal, a webhook
// command) never stalls the Deribit I/O thread that detected the problem.
//
// push() is thread-safe and never blocks. Sinks run one after another on the notifier
// thread, in the order they were added; a sink that throws is logged and skipped.
class Notifier {
public:
    using Sink = std::function<void(const Alert&)>;

    explicit Notifier(std::size_t max_queue = 256) : max_queue_(max_queue) {}
    ~Notifier() { stop(); }
    Notifier(const Notifier&) = delete;
    Notifier& operator=(const Notifier&) = delete;

    void add_sink(std::string name, Sink sink);  // before start()
    void start();
    // Delivers what is already queued, then joins the thread.
    void stop();

    // Queues the alert. If max_queue alerts are already waiting it is dropped and counted.
    void push(Alert alert);

    std::uint64_t delivered() const noexcept { return delivered_.load(std::memory_order_relaxed); }
    std::uint64_t dropped() const noexcept { return dropped_.load(std::memory_order_relaxed); }
    std::vector<std::string> sink_names() const;

private:
    void run();

    struct Named {
        std::string name;
        Sink sink;
    };
    std::vector<Named> sinks_;
    const std::size_t max_queue_;
    mutable std::mutex mu_;
    std::condition_variable cv_;
    std::deque<Alert> queue_;
    bool stopping_ = false;
    std::thread thread_;
    std::atomic<std::uint64_t> delivered_{0}, dropped_{0};
};

// Built-in sinks ---------------------------------------------------------------------------

// A highlighted block on stderr (plus the terminal bell for warning/critical).
Notifier::Sink console_sink();
// One line in the engine log file ("RISK CRITICAL [rule] ..."), at INFO level so it is not
// echoed to the terminal next to console_sink's block.
Notifier::Sink log_sink();
// Runs `command` through the shell for each alert and writes the alert's JSON (see
// to_json) to its standard input, e.g. a curl to a Slack/Teams webhook or a desktop
// notifier. The alert text never becomes part of the command line, so it can't inject
// shell syntax. Waits for the command to finish (on the notifier thread).
Notifier::Sink command_sink(std::string command);

}  // namespace de::risk
