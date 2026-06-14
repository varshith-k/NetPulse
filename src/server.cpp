#include "server.hpp"

#include "net_utils.hpp"

#include <arpa/inet.h>
#include <chrono>
#include <csignal>
#include <iostream>
#include <netinet/in.h>
#include <sstream>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

namespace netpulse {

namespace {
std::atomic<bool>* g_running = nullptr;

void signal_handler(int) {
    if (g_running != nullptr) {
        g_running->store(false);
    }
}
} // namespace

Server::Server(std::uint16_t port, bool udp_heartbeat, std::uint16_t udp_port, Logger& logger)
    : port_(port),
      udp_heartbeat_(udp_heartbeat),
      udp_port_(udp_port),
      listen_fd_(-1),
      running_(false),
      next_message_id_(1),
      logger_(logger) {}

Server::~Server() {
    stop();
}

void Server::run() {
    listen_fd_ = create_tcp_server_socket(port_);
    running_.store(true);
    g_running = &running_;
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    logger_.info("server_started", "tcp_port=" + std::to_string(port_));

    const unsigned worker_count = std::max(2u, std::thread::hardware_concurrency());
    for (unsigned i = 0; i < worker_count; ++i) {
        worker_threads_.emplace_back(&Server::worker_loop, this);
    }

    accept_thread_ = std::thread(&Server::accept_loop, this);
    metrics_thread_ = std::thread(&Server::metrics_loop, this);
    if (udp_heartbeat_) {
        heartbeat_thread_ = std::thread(&Server::udp_heartbeat_loop, this);
    }

    while (running_.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    stop();
}

void Server::stop() {
    const bool was_running = running_.exchange(false);
    if (listen_fd_ >= 0) {
        close_socket(listen_fd_);
        listen_fd_ = -1;
    }

    {
        std::lock_guard<std::shared_mutex> lock(clients_mutex_);
        for (auto& [_, client] : clients_) {
            client->connected.store(false);
            close_socket(client->fd);
        }
        clients_.clear();
    }

    pending_cv_.notify_all();

    if (accept_thread_.joinable()) accept_thread_.join();
    if (metrics_thread_.joinable()) metrics_thread_.join();
    if (heartbeat_thread_.joinable()) heartbeat_thread_.join();
    for (auto& w : worker_threads_) {
        if (w.joinable()) w.join();
    }
    worker_threads_.clear();

    if (was_running) {
        logger_.info("server_stopped", metrics_.snapshot_json());
    }
}

void Server::accept_loop() {
    while (running_.load()) {
        sockaddr_in addr{};
        socklen_t len = sizeof(addr);
        int client_fd = ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
        if (client_fd < 0) {
            if (running_.load()) {
                logger_.warn("accept_failed", "accept() returned error");
            }
            continue;
        }

        set_tcp_nodelay(client_fd);

        auto session = std::make_shared<ClientSession>();
        session->fd = client_fd;
        session->endpoint = peer_name(client_fd);
        logger_.info("connection_open", "endpoint=" + session->endpoint);

        {
            std::lock_guard<std::mutex> lock(pending_mutex_);
            pending_clients_.push(session);
        }
        pending_cv_.notify_one();
    }
}

void Server::worker_loop() {
    while (running_.load()) {
        std::shared_ptr<ClientSession> session;
        {
            std::unique_lock<std::mutex> lock(pending_mutex_);
            pending_cv_.wait(lock, [this] {
                return !pending_clients_.empty() || !running_.load();
            });
            if (!running_.load() && pending_clients_.empty()) {
                break;
            }
            if (pending_clients_.empty()) {
                continue;
            }
            session = pending_clients_.front();
            pending_clients_.pop();
        }
        handle_client(session);
    }
}

void Server::metrics_loop() {
    while (running_.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        if (running_.load()) {
            logger_.info("metrics", metrics_.snapshot_json());
        }
    }
}

void Server::udp_heartbeat_loop() {
    int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        logger_.warn("udp_heartbeat_disabled", "unable to create UDP socket");
        return;
    }

    int yes = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_BROADCAST);
    addr.sin_port = htons(udp_port_);

    while (running_.load()) {
        std::ostringstream payload;
        payload << "NETPULSE_HEARTBEAT tcp_port=" << port_
                << " active_clients=" << metrics_.active_clients()
                << " ts_ms=" << now_epoch_ms();
        const std::string wire = payload.str();
        ::sendto(fd, wire.data(), wire.size(), 0, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        logger_.debug("udp_heartbeat_sent", wire);
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }

    close_socket(fd);
}

void Server::handle_client(std::shared_ptr<ClientSession> session) {
    bool registered = false;
    while (running_.load() && session->connected.load()) {
        auto frame = recv_frame(session->fd);
        if (!frame.has_value()) {
            break;
        }

        Message message;
        try {
            message = parse_message(*frame);
        } catch (const std::exception& ex) {
            logger_.warn("protocol_error", std::string("endpoint=") + session->endpoint + " error=" + ex.what());
            continue;
        }

        if (!registered) {
            if (message.type != MessageType::Join) {
                logger_.warn("join_required", "endpoint=" + session->endpoint);
                break;
            }
            register_session(session, trim(message.sender.empty() ? message.body : message.sender));
            metrics_.client_connected();
            registered = true;
            logger_.info("client_joined", "name=" + session->name + " endpoint=" + session->endpoint);

            Message welcome{MessageType::System, next_message_id_.fetch_add(1), now_epoch_ms(), "server", session->name,
                            "connected as " + session->name};
            send_to(session, welcome);
            Message announcement{MessageType::System, next_message_id_.fetch_add(1), now_epoch_ms(), "server", "",
                                 session->name + " joined"};
            broadcast(announcement, session->name);
            continue;
        }

        metrics_.message_received();
        if (message.sent_at_ms > 0) {
            const auto latency_ms = now_epoch_ms() - message.sent_at_ms;
            metrics_.observe_latency(std::chrono::milliseconds(latency_ms));
        }
        route_message(session, message);
    }

    if (registered) {
        remove_client(session->name, session->fd);
    } else {
        close_socket(session->fd);
    }
}

void Server::route_message(const std::shared_ptr<ClientSession>& session, const Message& message) {
    if (message.type == MessageType::Leave) {
        session->connected.store(false);
        return;
    }

    if (message.type == MessageType::Ping) {
        Message pong{MessageType::Pong, message.id, now_epoch_ms(), "server", session->name, "pong"};
        send_to(session, pong);
        return;
    }

    Message routed = message;
    routed.sender = session->name;
    if (routed.id == 0) {
        routed.id = next_message_id_.fetch_add(1);
    }

    if (message.type == MessageType::Direct && !message.target.empty()) {
        std::shared_ptr<ClientSession> target;
        {
            std::shared_lock<std::shared_mutex> lock(clients_mutex_);
            auto it = clients_.find(message.target);
            if (it != clients_.end()) {
                target = it->second;
            }
        }
        if (target && send_to(target, routed)) {
            Message ack{MessageType::Ack, message.id, now_epoch_ms(), "server", session->name,
                        "delivered to " + message.target};
            send_to(session, ack);
        } else {
            metrics_.delivery_failed();
            Message fail{MessageType::System, next_message_id_.fetch_add(1), now_epoch_ms(), "server", session->name,
                         "delivery failed for " + message.target};
            send_to(session, fail);
        }
        return;
    }

    logger_.info("message_route", "from=" + session->name + " bytes=" + std::to_string(message.body.size()));
    broadcast(routed, session->name);
    Message ack{MessageType::Ack, message.id, now_epoch_ms(), "server", session->name, "broadcast delivered"};
    send_to(session, ack);
}

void Server::broadcast(const Message& message, const std::string& exclude_name) {
    std::vector<std::shared_ptr<ClientSession>> targets;
    {
        std::shared_lock<std::shared_mutex> lock(clients_mutex_);
        for (const auto& [name, client] : clients_) {
            if (name != exclude_name) {
                targets.push_back(client);
            }
        }
    }

    for (const auto& target : targets) {
        send_to(target, message);
    }
}

bool Server::send_to(const std::shared_ptr<ClientSession>& session, const Message& message) {
    if (!session || !session->connected.load()) {
        return false;
    }

    std::lock_guard<std::mutex> lock(session->send_mutex);
    const bool ok = send_frame(session->fd, serialize_message(message));
    if (ok) {
        metrics_.message_delivered();
        logger_.debug("message_delivered", "to=" + session->name + " id=" + std::to_string(message.id));
    } else {
        metrics_.delivery_failed();
        session->connected.store(false);
        logger_.warn("message_delivery_failed", "to=" + session->name);
    }
    return ok;
}

void Server::remove_client(const std::string& name, int fd) {
    bool removed = false;
    {
        std::lock_guard<std::shared_mutex> lock(clients_mutex_);
        auto it = clients_.find(name);
        if (it != clients_.end() && it->second->fd == fd) {
            it->second->connected.store(false);
            clients_.erase(it);
            removed = true;
        }
    }

    close_socket(fd);
    if (removed) {
        metrics_.client_disconnected();
        logger_.info("client_left", "name=" + name);
        Message announcement{MessageType::System, next_message_id_.fetch_add(1), now_epoch_ms(), "server", "",
                             name + " left"};
        broadcast(announcement, name);
    }
}

void Server::register_session(std::shared_ptr<ClientSession>& session, const std::string& requested) {
    const std::string base = requested.empty() ? "client" : requested;
    std::string candidate = base;
    int suffix = 2;
    std::lock_guard<std::shared_mutex> lock(clients_mutex_);
    while (clients_.find(candidate) != clients_.end()) {
        candidate = base + "_" + std::to_string(suffix++);
    }
    session->name = candidate;
    clients_[candidate] = session;
}

} // namespace netpulse

int main(int argc, char* argv[]) {
    std::uint16_t port = 5050;
    std::uint16_t udp_port = 5051;
    bool heartbeat = true;
    bool verbose = false;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--port" && i + 1 < argc) {
            port = static_cast<std::uint16_t>(std::stoi(argv[++i]));
        } else if (arg == "--udp-port" && i + 1 < argc) {
            udp_port = static_cast<std::uint16_t>(std::stoi(argv[++i]));
        } else if (arg == "--no-udp") {
            heartbeat = false;
        } else if (arg == "--verbose") {
            verbose = true;
        } else if (arg == "--help") {
            std::cout << "Usage: netpulse_server [--port 5050] [--udp-port 5051] [--no-udp] [--verbose]\n";
            return 0;
        }
    }

    netpulse::Logger logger(verbose);
    try {
        netpulse::Server server(port, heartbeat, udp_port, logger);
        server.run();
    } catch (const std::exception& ex) {
        logger.error("server_error", ex.what());
        return 1;
    }
    return 0;
}
