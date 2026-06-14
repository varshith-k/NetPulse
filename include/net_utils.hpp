#pragma once

#include <cstdint>
#include <optional>
#include <string>

namespace netpulse {

constexpr int kBacklog = 64;
constexpr std::size_t kMaxFrameSize = 64 * 1024;

struct Endpoint {
    std::string host;
    std::uint16_t port;
};

int create_tcp_server_socket(std::uint16_t port, int backlog = kBacklog);
int connect_tcp_socket(const std::string& host, std::uint16_t port);
int create_udp_socket(std::uint16_t port, bool enable_broadcast);

bool send_all(int fd, const void* data, std::size_t length);
bool send_frame(int fd, const std::string& payload);
std::optional<std::string> recv_frame(int fd);

void set_nonblocking(int fd);
void set_tcp_nodelay(int fd);
void close_socket(int fd);
std::string peer_name(int fd);
std::string now_iso8601();
std::uint64_t now_epoch_ms();
std::string trim(const std::string& value);

} // namespace netpulse
