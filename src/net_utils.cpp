#include "net_utils.hpp"

#include <arpa/inet.h>
#include <chrono>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <netdb.h>
#include <netinet/in.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <sstream>
#include <stdexcept>
#include <sys/socket.h>
#include <unistd.h>

namespace netpulse {

int create_tcp_server_socket(std::uint16_t port, int backlog) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        throw std::runtime_error("socket() failed");
    }

    int yes = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        close_socket(fd);
        throw std::runtime_error("bind() failed on TCP port " + std::to_string(port));
    }

    if (::listen(fd, backlog) < 0) {
        close_socket(fd);
        throw std::runtime_error("listen() failed");
    }
    return fd;
}

int connect_tcp_socket(const std::string& host, std::uint16_t port) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    addrinfo* result = nullptr;
    const std::string service = std::to_string(port);
    if (::getaddrinfo(host.c_str(), service.c_str(), &hints, &result) != 0) {
        throw std::runtime_error("getaddrinfo() failed for " + host);
    }

    int fd = -1;
    for (addrinfo* rp = result; rp != nullptr; rp = rp->ai_next) {
        fd = ::socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) {
            continue;
        }
        if (::connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) {
            break;
        }
        close_socket(fd);
        fd = -1;
    }
    ::freeaddrinfo(result);

    if (fd < 0) {
        throw std::runtime_error("connect() failed to " + host + ":" + std::to_string(port));
    }
    return fd;
}

int create_udp_socket(std::uint16_t port, bool enable_broadcast) {
    int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        throw std::runtime_error("udp socket() failed");
    }

    int yes = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    if (enable_broadcast) {
        ::setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes));
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        close_socket(fd);
        throw std::runtime_error("bind() failed on UDP port " + std::to_string(port));
    }
    return fd;
}

bool send_all(int fd, const void* data, std::size_t length) {
    const auto* buffer = static_cast<const char*>(data);
    std::size_t sent = 0;
    while (sent < length) {
        const ssize_t n = ::send(fd, buffer + sent, length - sent, 0);
        if (n <= 0) {
            return false;
        }
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

bool send_frame(int fd, const std::string& payload) {
    if (payload.size() > kMaxFrameSize) {
        return false;
    }
    const std::uint32_t size = htonl(static_cast<std::uint32_t>(payload.size()));
    return send_all(fd, &size, sizeof(size)) && send_all(fd, payload.data(), payload.size());
}

std::optional<std::string> recv_frame(int fd) {
    std::uint32_t network_size = 0;
    char* header = reinterpret_cast<char*>(&network_size);
    std::size_t received = 0;
    while (received < sizeof(network_size)) {
        const ssize_t n = ::recv(fd, header + received, sizeof(network_size) - received, 0);
        if (n <= 0) {
            return std::nullopt;
        }
        received += static_cast<std::size_t>(n);
    }

    const std::uint32_t size = ntohl(network_size);
    if (size > kMaxFrameSize) {
        return std::nullopt;
    }

    std::string payload(size, '\0');
    received = 0;
    while (received < size) {
        const ssize_t n = ::recv(fd, payload.data() + received, size - received, 0);
        if (n <= 0) {
            return std::nullopt;
        }
        received += static_cast<std::size_t>(n);
    }
    return payload;
}

void set_nonblocking(int fd) {
    ::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
}

void set_tcp_nodelay(int fd) {
    int yes = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
}

void close_socket(int fd) {
    if (fd >= 0) {
        ::shutdown(fd, SHUT_RDWR);
        ::close(fd);
    }
}

std::string peer_name(int fd) {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getpeername(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) {
        return "unknown";
    }

    char ip[INET_ADDRSTRLEN] = {0};
    ::inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));
    return std::string(ip) + ":" + std::to_string(ntohs(addr.sin_port));
}

std::string now_iso8601() {
    const auto now = std::chrono::system_clock::now();
    const std::time_t tt = std::chrono::system_clock::to_time_t(now);
    std::tm tm{};
    gmtime_r(&tt, &tm);
    std::ostringstream stream;
    stream << std::put_time(&tm, "%Y-%m-%dT%H:%M:%SZ");
    return stream.str();
}

std::uint64_t now_epoch_ms() {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
}

std::string trim(const std::string& value) {
    const auto first = value.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) {
        return "";
    }
    const auto last = value.find_last_not_of(" \t\r\n");
    return value.substr(first, last - first + 1);
}

} // namespace netpulse
