#pragma once

#include "logger.hpp"

#include <atomic>
#include <cstdint>
#include <string>
#include <thread>

namespace netpulse {

class Client {
public:
    Client(std::string host, std::uint16_t port, std::string name, Logger& logger);
    ~Client();

    int run_interactive();
    int run_scripted(int messages, int delay_ms);
    void stop();

private:
    bool connect_to_server();
    void receive_loop();
    bool send_chat(const std::string& body);
    bool send_direct(const std::string& target, const std::string& body);
    bool send_leave();

    std::string host_;
    std::uint16_t port_;
    std::string name_;
    Logger& logger_;
    int fd_;
    std::atomic<bool> running_;
    std::atomic<std::uint64_t> next_message_id_;
    std::thread receiver_;
};

} // namespace netpulse
