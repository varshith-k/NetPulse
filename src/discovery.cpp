#include "net_utils.hpp"

#include <arpa/inet.h>
#include <chrono>
#include <iostream>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

int main(int argc, char* argv[]) {
    std::uint16_t udp_port = 5051;
    int seconds = 10;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--udp-port" && i + 1 < argc) {
            udp_port = static_cast<std::uint16_t>(std::stoi(argv[++i]));
        } else if (arg == "--seconds" && i + 1 < argc) {
            seconds = std::stoi(argv[++i]);
        } else if (arg == "--help") {
            std::cout << "Usage: netpulse_discovery [--udp-port 5051] [--seconds 10]\n";
            return 0;
        }
    }

    try {
        const int fd = netpulse::create_udp_socket(udp_port, false);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(seconds);
        std::cout << "Listening for UDP NetPulse heartbeat on port " << udp_port << "...\n";

        while (std::chrono::steady_clock::now() < deadline) {
            timeval timeout{};
            timeout.tv_sec = 1;
            ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

            char buffer[1024] = {0};
            sockaddr_in sender{};
            socklen_t len = sizeof(sender);
            const ssize_t n = ::recvfrom(fd, buffer, sizeof(buffer) - 1, 0,
                                         reinterpret_cast<sockaddr*>(&sender), &len);
            if (n > 0) {
                char ip[INET_ADDRSTRLEN] = {0};
                ::inet_ntop(AF_INET, &sender.sin_addr, ip, sizeof(ip));
                std::cout << ip << ":" << ntohs(sender.sin_port) << " " << buffer << "\n";
            }
        }

        netpulse::close_socket(fd);
    } catch (const std::exception& ex) {
        std::cerr << "discovery error: " << ex.what() << "\n";
        return 1;
    }

    return 0;
}
