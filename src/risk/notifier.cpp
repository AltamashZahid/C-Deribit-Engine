#include "risk/notifier.hpp"

#include <cstdio>
#include <exception>
#include <utility>

#include "common/logger.hpp"

namespace de::risk {

void Notifier::add_sink(std::string name, Sink sink) { sinks_.push_back({std::move(name), std::move(sink)}); }

std::vector<std::string> Notifier::sink_names() const {
    std::vector<std::string> out;
    for (const auto& s : sinks_) out.push_back(s.name);
    return out;
}

void Notifier::start() {
    std::lock_guard lock(mu_);
    if (thread_.joinable()) return;
    stopping_ = false;
    thread_ = std::thread([this] { run(); });
}

void Notifier::stop() {
    {
        std::lock_guard lock(mu_);
        stopping_ = true;
    }
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
}

void Notifier::push(Alert alert) {
    {
        std::lock_guard lock(mu_);
        if (queue_.size() >= max_queue_) {
            dropped_.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        queue_.push_back(std::move(alert));
    }
    cv_.notify_one();
}

void Notifier::run() {
    std::unique_lock lock(mu_);
    for (;;) {
        cv_.wait(lock, [this] { return stopping_ || !queue_.empty(); });
        if (queue_.empty()) return;  // stopping, and everything was delivered
        Alert a = std::move(queue_.front());
        queue_.pop_front();
        lock.unlock();
        for (const auto& s : sinks_) {
            try {
                s.sink(a);
            } catch (const std::exception& e) {
                LOG_WARN("alert sink '{}' failed: {}", s.name, e.what());
            }
        }
        delivered_.fetch_add(1, std::memory_order_relaxed);
        lock.lock();
    }
}

Notifier::Sink console_sink() {
    return [](const Alert& a) {
        if (a.recovered()) {
            std::fprintf(stderr, "\n--- RISK OK       %s\n", a.message.c_str());
        } else {
            std::fprintf(stderr, "\a\n!!! RISK %-8s [%s] %s\n", a.level == Level::Critical ? "CRITICAL" : "WARNING",
                         a.subject.c_str(), a.message.c_str());
        }
        std::fflush(stderr);
    };
}

Notifier::Sink log_sink() {
    // Logged at INFO so it lands in the log file without being printed to the terminal a
    // second time (console_sink already shows it there; the console log level is WARN).
    return [](const Alert& a) {
        LOG_INFO("RISK {} [{}] {}", a.level == Level::Critical ? "CRITICAL" : a.level == Level::Warning ? "WARNING" : "OK",
                 a.rule, a.message);
    };
}

Notifier::Sink command_sink(std::string command) {
    return [command = std::move(command)](const Alert& a) {
#ifdef _WIN32
        FILE* p = _popen(command.c_str(), "w");
#else
        FILE* p = popen(command.c_str(), "w");
#endif
        if (!p) {
            LOG_WARN("alert command could not be started: {}", command);
            return;
        }
        const auto body = to_json(a) + "\n";
        std::fwrite(body.data(), 1, body.size(), p);
#ifdef _WIN32
        const int rc = _pclose(p);
#else
        const int rc = pclose(p);
#endif
        if (rc != 0) LOG_WARN("alert command exited with status {}", rc);
    };
}

}  // namespace de::risk
