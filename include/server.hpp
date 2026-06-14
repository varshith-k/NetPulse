#pragma once

#include "logger.hpp"
#include "metrics.hpp"
#include "protocol.hpp"

#include <atomic>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <poll.h>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace netpulse {

struct ClientSession {
    int fd = -1;
    std::string name;
    std::string endpoint;
    bool connected  = true;
    bool registered = false;

    // Non-blocking read state machine — accumulates partial frame data
    enum class ReadPhase { kHeader, kPayload };
    ReadPhase     read_phase    = ReadPhase::kHeader;
    std::uint8_t  header_buf[4] = {};
    std::size_t   header_read   = 0;
    std::string   payload_buf;
    std::uint32_t expected_size = 0;
    std::size_t   payload_read  = 0;

    // Non-blocking write queue — drained when POLLOUT fires
    std::deque<std::string> write_queue;
    std::size_t             write_offset = 0;
};

class Server {
public:
    Server(std::uint16_t port, bool udp_heartbeat, std::uint16_t udp_port, Logger& logger);
    ~Server();

    void run();
    void stop();

private:
    void accept_loop();
    void reactor_loop();
    void metrics_loop();
    void udp_heartbeat_loop();

    void drain_incoming();
    bool handle_readable(std::shared_ptr<ClientSession>& session);
    bool flush_writes(std::shared_ptr<ClientSession>& session);
    void process_frame(std::shared_ptr<ClientSession>& session, const std::string& payload);
    void route_message(std::shared_ptr<ClientSession>& session, const Message& message);
    void broadcast(const Message& message, const std::string& exclude_name = "");
    bool send_to(std::shared_ptr<ClientSession>& session, const Message& message);
    void register_session(std::shared_ptr<ClientSession>& session, const std::string& requested);
    void disconnect_session(std::shared_ptr<ClientSession>& session);

    std::uint16_t port_;
    bool          udp_heartbeat_;
    std::uint16_t udp_port_;
    int           listen_fd_;
    std::atomic<bool>          running_;
    std::atomic<std::uint64_t> next_message_id_;
    Logger&  logger_;
    Metrics  metrics_;

    // Reactor-thread-owned — no locking needed
    std::unordered_map<std::string, std::shared_ptr<ClientSession>> clients_;
    std::unordered_map<int,         std::shared_ptr<ClientSession>> fd_sessions_;
    std::vector<pollfd> pollfds_;

    // Cross-thread handoff: accept thread -> reactor thread
    std::mutex incoming_mutex_;
    std::vector<std::shared_ptr<ClientSession>> incoming_sessions_;
    int wakeup_rd_ = -1;
    int wakeup_wr_ = -1;

    std::thread accept_thread_;
    std::thread reactor_thread_;
    std::thread metrics_thread_;
    std::thread heartbeat_thread_;
};

} // namespace netpulse
