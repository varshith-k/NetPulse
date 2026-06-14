#include "client.hpp"

#include "net_utils.hpp"
#include "protocol.hpp"

#include <chrono>
#include <iostream>
#include <sstream>

namespace netpulse {

Client::Client(std::string host, std::uint16_t port, std::string name, Logger& logger)
    : host_(std::move(host)),
      port_(port),
      name_(std::move(name)),
      logger_(logger),
      fd_(-1),
      running_(false),
      next_message_id_(1) {}

Client::~Client() {
    stop();
}

int Client::run_interactive() {
    if (!connect_to_server()) {
        return 1;
    }

    std::cout << "Connected. Type messages, /dm <name> <text>, /ping, or /quit.\n";
    std::string line;
    while (running_.load() && std::getline(std::cin, line)) {
        line = trim(line);
        if (line.empty()) {
            continue;
        }
        if (line == "/quit") {
            send_leave();
            break;
        }
        if (line == "/ping") {
            Message ping{MessageType::Ping, next_message_id_.fetch_add(1), now_epoch_ms(), name_, "server", "ping"};
            send_frame(fd_, serialize_message(ping));
            continue;
        }
        if (line.rfind("/dm ", 0) == 0) {
            std::istringstream stream(line.substr(4));
            std::string target;
            stream >> target;
            std::string body;
            std::getline(stream, body);
            send_direct(target, trim(body));
            continue;
        }
        send_chat(line);
    }
    stop();
    return 0;
}

int Client::run_scripted(int messages, int delay_ms) {
    if (!connect_to_server()) {
        return 1;
    }
    for (int i = 0; i < messages && running_.load(); ++i) {
        send_chat("load-test message " + std::to_string(i + 1) + " from " + name_);
        std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    send_leave();
    stop();
    return 0;
}

void Client::stop() {
    const bool was_running = running_.exchange(false);
    if (fd_ >= 0) {
        close_socket(fd_);
        fd_ = -1;
    }
    if (receiver_.joinable()) {
        receiver_.join();
    }
    if (was_running) {
        logger_.info("client_stopped", "name=" + name_);
    }
}

bool Client::connect_to_server() {
    try {
        fd_ = connect_tcp_socket(host_, port_);
        running_.store(true);
        Message join{MessageType::Join, next_message_id_.fetch_add(1), now_epoch_ms(), name_, "", name_};
        if (!send_frame(fd_, serialize_message(join))) {
            logger_.error("join_failed", "unable to send JOIN");
            return false;
        }
        receiver_ = std::thread(&Client::receive_loop, this);
        logger_.info("client_connected", "server=" + host_ + ":" + std::to_string(port_) + " name=" + name_);
        return true;
    } catch (const std::exception& ex) {
        logger_.error("connect_failed", ex.what());
        return false;
    }
}

void Client::receive_loop() {
    while (running_.load()) {
        auto frame = recv_frame(fd_);
        if (!frame.has_value()) {
            break;
        }

        try {
            const Message message = parse_message(*frame);
            const auto latency = message.sent_at_ms > 0 ? now_epoch_ms() - message.sent_at_ms : 0;
            std::cout << "[" << message_type_to_string(message.type) << "] "
                      << message.sender << " -> " << (message.target.empty() ? "all" : message.target)
                      << ": " << message.body << " (" << latency << " ms)" << std::endl;
        } catch (const std::exception& ex) {
            logger_.warn("receive_parse_failed", ex.what());
        }
    }
    running_.store(false);
}

bool Client::send_chat(const std::string& body) {
    Message message{MessageType::Chat, next_message_id_.fetch_add(1), now_epoch_ms(), name_, "", body};
    return send_frame(fd_, serialize_message(message));
}

bool Client::send_direct(const std::string& target, const std::string& body) {
    Message message{MessageType::Direct, next_message_id_.fetch_add(1), now_epoch_ms(), name_, target, body};
    return send_frame(fd_, serialize_message(message));
}

bool Client::send_leave() {
    Message message{MessageType::Leave, next_message_id_.fetch_add(1), now_epoch_ms(), name_, "", "bye"};
    return send_frame(fd_, serialize_message(message));
}

} // namespace netpulse

int main(int argc, char* argv[]) {
    std::string host = "127.0.0.1";
    std::uint16_t port = 5050;
    std::string name = "client";
    bool verbose = false;
    int scripted_messages = -1;
    int delay_ms = 100;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--host" && i + 1 < argc) {
            host = argv[++i];
        } else if (arg == "--port" && i + 1 < argc) {
            port = static_cast<std::uint16_t>(std::stoi(argv[++i]));
        } else if (arg == "--name" && i + 1 < argc) {
            name = argv[++i];
        } else if (arg == "--messages" && i + 1 < argc) {
            scripted_messages = std::stoi(argv[++i]);
        } else if (arg == "--delay-ms" && i + 1 < argc) {
            delay_ms = std::stoi(argv[++i]);
        } else if (arg == "--verbose") {
            verbose = true;
        } else if (arg == "--help") {
            std::cout << "Usage: netpulse_client [--host 127.0.0.1] [--port 5050] [--name alice]\n"
                      << "                       [--messages N] [--delay-ms 100] [--verbose]\n";
            return 0;
        }
    }

    netpulse::Logger logger(verbose);
    netpulse::Client client(host, port, name, logger);
    if (scripted_messages >= 0) {
        return client.run_scripted(scripted_messages, delay_ms);
    }
    return client.run_interactive();
}
