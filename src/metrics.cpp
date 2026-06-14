#include "metrics.hpp"

#include <iomanip>
#include <sstream>

namespace netpulse {

Metrics::Metrics()
    : started_at_(std::chrono::steady_clock::now()),
      active_clients_(0),
      messages_received_(0),
      messages_delivered_(0),
      delivery_failures_(0),
      latency_samples_(0),
      total_latency_us_(0) {}

void Metrics::client_connected() {
    active_clients_.fetch_add(1);
}

void Metrics::client_disconnected() {
    int current = active_clients_.load();
    while (current > 0 && !active_clients_.compare_exchange_weak(current, current - 1)) {}
}

void Metrics::message_received() {
    messages_received_.fetch_add(1);
}

void Metrics::message_delivered() {
    messages_delivered_.fetch_add(1);
}

void Metrics::delivery_failed() {
    delivery_failures_.fetch_add(1);
}

void Metrics::observe_latency(std::chrono::microseconds latency) {
    total_latency_us_.fetch_add(static_cast<std::uint64_t>(latency.count()));
    latency_samples_.fetch_add(1);
}

std::string Metrics::snapshot_json() const {
    std::ostringstream stream;
    stream << std::fixed << std::setprecision(2)
           << "{\"active_clients\":" << active_clients_.load()
           << ",\"messages_received\":" << messages_received_.load()
           << ",\"messages_delivered\":" << messages_delivered_.load()
           << ",\"delivery_failures\":" << delivery_failures_.load()
           << ",\"messages_per_sec\":" << messages_per_second()
           << ",\"avg_latency_ms\":" << average_latency_ms()
           << "}";
    return stream.str();
}

int Metrics::active_clients() const {
    return active_clients_.load();
}

double Metrics::messages_per_second() const {
    const auto elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - started_at_).count();
    if (elapsed <= 0.0) {
        return 0.0;
    }
    return static_cast<double>(messages_received_.load()) / elapsed;
}

double Metrics::average_latency_ms() const {
    const auto samples = latency_samples_.load();
    if (samples == 0) {
        return 0.0;
    }
    return static_cast<double>(total_latency_us_.load()) / static_cast<double>(samples) / 1000.0;
}

} // namespace netpulse
