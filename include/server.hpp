#pragma once

#include "logger.hpp"
#include "metrics.hpp"
#include "protocol.hpp"

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace netpulse {

struct ClientSession {
    int fd = -1;
    std::string name;
    std::string endpoint;
    std::atomic<bool> connected{true};
    std::mutex send_mutex;
};

class Server {
public:
    Server(std::uint16_t port, bool udp_heartbeat, std::uint16_t udp_port, Logger& logger);
    ~Server();

    void run();
    void stop();

private:
    void accept_loop();
    void worker_loop();
    void metrics_loop();
    void udp_heartbeat_loop();
    void handle_client(std::shared_ptr<ClientSession> session);
    void route_message(const std::shared_ptr<ClientSession>& session, const Message& message);
    void broadcast(const Message& message, const std::string& exclude_name = "");
    bool send_to(const std::shared_ptr<ClientSession>& session, const Message& message);
    void remove_client(const std::string& name, int fd);
    void register_session(std::shared_ptr<ClientSession>& session, const std::string& requested);

    std::uint16_t port_;
    bool udp_heartbeat_;
    std::uint16_t udp_port_;
    int listen_fd_;
    std::atomic<bool> running_;
    std::atomic<std::uint64_t> next_message_id_;
    Logger& logger_;
    Metrics metrics_;

    mutable std::shared_mutex clients_mutex_;
    std::unordered_map<std::string, std::shared_ptr<ClientSession>> clients_;

    std::mutex pending_mutex_;
    std::condition_variable pending_cv_;
    std::queue<std::shared_ptr<ClientSession>> pending_clients_;

    std::thread accept_thread_;
    std::thread metrics_thread_;
    std::thread heartbeat_thread_;
    std::vector<std::thread> worker_threads_;
};

} // namespace netpulse
