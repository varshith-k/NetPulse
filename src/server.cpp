#include "server.hpp"
#include "net_utils.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <iostream>
#include <netinet/in.h>
#include <sstream>
#include <sys/socket.h>
#include <unistd.h>

namespace netpulse {

namespace {
std::atomic<bool>* g_running = nullptr;
void signal_handler(int) {
    if (g_running) g_running->store(false);
}
} // namespace

Server::Server(std::uint16_t port, bool udp_heartbeat, std::uint16_t udp_port, Logger& logger)
    : port_(port), udp_heartbeat_(udp_heartbeat), udp_port_(udp_port),
      listen_fd_(-1), running_(false), next_message_id_(1), logger_(logger) {}

Server::~Server() { stop(); }

void Server::run() {
    int pipe_fds[2];
    ::pipe(pipe_fds);
    wakeup_rd_ = pipe_fds[0];
    wakeup_wr_ = pipe_fds[1];

    listen_fd_ = create_tcp_server_socket(port_);
    running_.store(true);
    g_running = &running_;
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    logger_.info("server_started", "tcp_port=" + std::to_string(port_));

    reactor_thread_  = std::thread(&Server::reactor_loop, this);
    accept_thread_   = std::thread(&Server::accept_loop, this);
    metrics_thread_  = std::thread(&Server::metrics_loop, this);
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

    // Wake reactor so it can exit its poll() loop
    if (wakeup_wr_ >= 0) {
        const char byte = 0;
        ::write(wakeup_wr_, &byte, 1);
    }

    if (listen_fd_ >= 0) {
        close_socket(listen_fd_);
        listen_fd_ = -1;
    }

    if (accept_thread_.joinable())    accept_thread_.join();
    if (reactor_thread_.joinable())   reactor_thread_.join();
    if (metrics_thread_.joinable())   metrics_thread_.join();
    if (heartbeat_thread_.joinable()) heartbeat_thread_.join();

    if (wakeup_rd_ >= 0) { ::close(wakeup_rd_); wakeup_rd_ = -1; }
    if (wakeup_wr_ >= 0) { ::close(wakeup_wr_); wakeup_wr_ = -1; }

    if (was_running) {
        logger_.info("server_stopped", metrics_.snapshot_json());
    }
}

// ── Accept thread ─────────────────────────────────────────────────────────────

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

        set_nonblocking(client_fd);
        set_tcp_nodelay(client_fd);

        auto session = std::make_shared<ClientSession>();
        session->fd       = client_fd;
        session->endpoint = peer_name(client_fd);
        logger_.info("connection_open", "endpoint=" + session->endpoint);

        {
            std::lock_guard<std::mutex> lock(incoming_mutex_);
            incoming_sessions_.push_back(std::move(session));
        }
        const char byte = 1;
        ::write(wakeup_wr_, &byte, 1); // wake reactor
    }
}

// ── Reactor thread ────────────────────────────────────────────────────────────

void Server::reactor_loop() {
    pollfds_.push_back({wakeup_rd_, POLLIN, 0});

    while (running_.load()) {
        // Arm POLLOUT for sessions with queued writes
        for (std::size_t i = 1; i < pollfds_.size(); ++i) {
            auto it = fd_sessions_.find(pollfds_[i].fd);
            if (it != fd_sessions_.end() && !it->second->write_queue.empty()) {
                pollfds_[i].events = POLLIN | POLLOUT;
            } else {
                pollfds_[i].events = POLLIN;
            }
        }

        const int ready = ::poll(pollfds_.data(), static_cast<nfds_t>(pollfds_.size()), 200);
        if (ready < 0) {
            if (errno == EINTR) continue;
            break;
        }

        // Drain wakeup pipe and pick up new sessions from accept thread
        if (pollfds_[0].revents & POLLIN) {
            char buf[64];
            ::read(wakeup_rd_, buf, sizeof(buf));
            drain_incoming();
        }

        // Process I/O events
        for (std::size_t i = 1; i < pollfds_.size(); ++i) {
            if (pollfds_[i].revents == 0) continue;
            const int fd = pollfds_[i].fd;
            auto it = fd_sessions_.find(fd);
            if (it == fd_sessions_.end()) continue;
            auto& session = it->second;

            bool ok = true;
            if (pollfds_[i].revents & (POLLERR | POLLHUP | POLLNVAL)) {
                ok = false;
            } else {
                if ((pollfds_[i].revents & POLLOUT) && ok) ok = flush_writes(session);
                if ((pollfds_[i].revents & POLLIN)  && ok) ok = handle_readable(session);
            }

            if (!ok || !session->connected) {
                session->connected = false;
            }
        }

        // Collect any sessions marked disconnected (by events or by send_to failures)
        std::vector<std::shared_ptr<ClientSession>> to_disconnect;
        for (auto& [fd, session] : fd_sessions_) {
            if (!session->connected) to_disconnect.push_back(session);
        }
        for (auto& session : to_disconnect) {
            disconnect_session(session);
        }

        // Remove stale pollfd entries for disconnected sessions
        pollfds_.erase(
            std::remove_if(pollfds_.begin() + 1, pollfds_.end(),
                [this](const pollfd& pfd) {
                    return fd_sessions_.find(pfd.fd) == fd_sessions_.end();
                }),
            pollfds_.end());
    }

    // Shutdown: close all remaining sessions
    for (auto& [fd, session] : fd_sessions_) {
        close_socket(fd);
    }
    fd_sessions_.clear();
    clients_.clear();
}

void Server::drain_incoming() {
    std::vector<std::shared_ptr<ClientSession>> batch;
    {
        std::lock_guard<std::mutex> lock(incoming_mutex_);
        batch.swap(incoming_sessions_);
    }
    for (auto& session : batch) {
        const int fd = session->fd;
        fd_sessions_[fd] = session;
        pollfds_.push_back({fd, POLLIN, 0});
    }
}

// ── Non-blocking I/O ──────────────────────────────────────────────────────────

bool Server::handle_readable(std::shared_ptr<ClientSession>& session) {
    // Keep reading until EAGAIN — fully drain the socket buffer
    while (true) {
        if (session->read_phase == ClientSession::ReadPhase::kHeader) {
            const std::size_t want = 4 - session->header_read;
            const ssize_t n = ::recv(session->fd,
                                     session->header_buf + session->header_read,
                                     want, 0);
            if (n < 0) return errno == EAGAIN || errno == EWOULDBLOCK;
            if (n == 0) return false; // clean EOF
            session->header_read += static_cast<std::size_t>(n);
            if (session->header_read == 4) {
                std::uint32_t net_size;
                std::memcpy(&net_size, session->header_buf, 4);
                const std::uint32_t size = ntohl(net_size);
                if (size > kMaxFrameSize) return false;
                session->expected_size = size;
                session->payload_buf.resize(size);
                session->payload_read = 0;
                session->read_phase   = ClientSession::ReadPhase::kPayload;
            }
        } else {
            const std::size_t want = session->expected_size - session->payload_read;
            const ssize_t n = ::recv(session->fd,
                                     session->payload_buf.data() + session->payload_read,
                                     want, 0);
            if (n < 0) return errno == EAGAIN || errno == EWOULDBLOCK;
            if (n == 0) return false;
            session->payload_read += static_cast<std::size_t>(n);
            if (session->payload_read == session->expected_size) {
                std::string frame = std::move(session->payload_buf);
                session->payload_buf.clear();
                session->header_read = 0;
                session->read_phase  = ClientSession::ReadPhase::kHeader;
                process_frame(session, frame);
                if (!session->connected) return false;
            }
        }
    }
}

bool Server::flush_writes(std::shared_ptr<ClientSession>& session) {
    while (!session->write_queue.empty()) {
        const std::string& front = session->write_queue.front();
        while (session->write_offset < front.size()) {
            const ssize_t n = ::send(session->fd,
                                     front.data() + session->write_offset,
                                     front.size() - session->write_offset,
                                     MSG_NOSIGNAL);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) return true; // POLLOUT will retry
                return false;
            }
            session->write_offset += static_cast<std::size_t>(n);
        }
        session->write_queue.pop_front();
        session->write_offset = 0;
    }
    return true;
}

bool Server::send_to(std::shared_ptr<ClientSession>& session, const Message& message) {
    if (!session->connected) return false;

    const std::string payload = serialize_message(message);
    std::uint32_t net_size = htonl(static_cast<std::uint32_t>(payload.size()));
    std::string frame(sizeof(net_size) + payload.size(), '\0');
    std::memcpy(frame.data(), &net_size, sizeof(net_size));
    std::memcpy(frame.data() + sizeof(net_size), payload.data(), payload.size());

    // Try immediate write first; only queue if the socket buffer is full
    if (session->write_queue.empty()) {
        std::size_t sent = 0;
        while (sent < frame.size()) {
            const ssize_t n = ::send(session->fd, frame.data() + sent,
                                     frame.size() - sent, MSG_NOSIGNAL);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    session->write_queue.push_back(frame.substr(sent));
                    session->write_offset = 0;
                    break;
                }
                session->connected = false;
                return false;
            }
            sent += static_cast<std::size_t>(n);
        }
    } else {
        session->write_queue.push_back(std::move(frame));
    }

    metrics_.message_delivered();
    logger_.debug("message_sent", "to=" + session->name + " id=" + std::to_string(message.id));
    return true;
}

// ── Message processing ────────────────────────────────────────────────────────

void Server::process_frame(std::shared_ptr<ClientSession>& session, const std::string& payload) {
    Message message;
    try {
        message = parse_message(payload);
    } catch (const std::exception& ex) {
        logger_.warn("protocol_error", "endpoint=" + session->endpoint + " error=" + ex.what());
        return;
    }

    if (!session->registered) {
        if (message.type != MessageType::Join) {
            logger_.warn("join_required", "endpoint=" + session->endpoint);
            session->connected = false;
            return;
        }
        register_session(session, trim(message.sender.empty() ? message.body : message.sender));
        metrics_.client_connected();
        session->registered = true;
        logger_.info("client_joined", "name=" + session->name + " endpoint=" + session->endpoint);

        Message welcome{MessageType::System, next_message_id_.fetch_add(1), now_epoch_ms(),
                        "server", session->name, "connected as " + session->name};
        send_to(session, welcome);
        Message announcement{MessageType::System, next_message_id_.fetch_add(1), now_epoch_ms(),
                              "server", "", session->name + " joined"};
        broadcast(announcement, session->name);
        return;
    }

    metrics_.message_received();
    if (message.sent_at_ms > 0) {
        metrics_.observe_latency(std::chrono::milliseconds(now_epoch_ms() - message.sent_at_ms));
    }
    route_message(session, message);
}

void Server::route_message(std::shared_ptr<ClientSession>& session, const Message& message) {
    if (message.type == MessageType::Leave) {
        session->connected = false;
        return;
    }

    if (message.type == MessageType::Ping) {
        Message pong{MessageType::Pong, message.id, now_epoch_ms(), "server", session->name, "pong"};
        send_to(session, pong);
        return;
    }

    Message routed = message;
    routed.sender = session->name;
    if (routed.id == 0) routed.id = next_message_id_.fetch_add(1);

    if (message.type == MessageType::Direct && !message.target.empty()) {
        auto it = clients_.find(message.target);
        if (it != clients_.end() && send_to(it->second, routed)) {
            Message ack{MessageType::Ack, message.id, now_epoch_ms(), "server", session->name,
                        "delivered to " + message.target};
            send_to(session, ack);
        } else {
            metrics_.delivery_failed();
            Message fail{MessageType::System, next_message_id_.fetch_add(1), now_epoch_ms(),
                         "server", session->name, "delivery failed for " + message.target};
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
    // Snapshot targets so iterating clients_ is safe if disconnect_session modifies it
    std::vector<std::shared_ptr<ClientSession>> targets;
    targets.reserve(clients_.size());
    for (auto& [name, client] : clients_) {
        if (name != exclude_name) targets.push_back(client);
    }
    for (auto& target : targets) {
        send_to(target, message); // failures surface via connected=false; reactor cleans up
    }
}

void Server::register_session(std::shared_ptr<ClientSession>& session, const std::string& requested) {
    const std::string base = requested.empty() ? "client" : requested;
    std::string candidate = base;
    int suffix = 2;
    while (clients_.find(candidate) != clients_.end()) {
        candidate = base + "_" + std::to_string(suffix++);
    }
    session->name      = candidate;
    clients_[candidate] = session;
}

void Server::disconnect_session(std::shared_ptr<ClientSession>& session) {
    const int fd = session->fd;
    fd_sessions_.erase(fd);
    close_socket(fd);

    if (session->registered) {
        clients_.erase(session->name);
        metrics_.client_disconnected();
        logger_.info("client_left", "name=" + session->name);
        Message announcement{MessageType::System, next_message_id_.fetch_add(1), now_epoch_ms(),
                              "server", "", session->name + " left"};
        broadcast(announcement, session->name);
    }
}

// ── Background threads ────────────────────────────────────────────────────────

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
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_BROADCAST);
    addr.sin_port        = htons(udp_port_);

    while (running_.load()) {
        std::ostringstream payload;
        payload << "NETPULSE_HEARTBEAT tcp_port=" << port_
                << " active_clients=" << metrics_.active_clients()
                << " ts_ms=" << now_epoch_ms();
        const std::string wire = payload.str();
        ::sendto(fd, wire.data(), wire.size(), 0,
                 reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        logger_.debug("udp_heartbeat_sent", wire);
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }

    close_socket(fd);
}

} // namespace netpulse

int main(int argc, char* argv[]) {
    std::uint16_t port = 5050;
    std::uint16_t udp_port = 5051;
    bool heartbeat = true;
    bool verbose   = false;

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
