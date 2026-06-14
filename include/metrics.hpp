#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>

namespace netpulse {

class Metrics {
public:
    Metrics();

    void client_connected();
    void client_disconnected();
    void message_received();
    void message_delivered();
    void delivery_failed();
    void observe_latency(std::chrono::microseconds latency);

    std::string snapshot_json() const;
    int active_clients() const;

private:
    double messages_per_second() const;
    double average_latency_ms() const;

    std::chrono::steady_clock::time_point started_at_;
    std::atomic<int> active_clients_;
    std::atomic<std::uint64_t> messages_received_;
    std::atomic<std::uint64_t> messages_delivered_;
    std::atomic<std::uint64_t> delivery_failures_;
    std::atomic<std::uint64_t> latency_samples_;
    std::atomic<std::uint64_t> total_latency_us_;
};

} // namespace netpulse
