// SPDX-License-Identifier: MIT
#pragma once

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>

#include "usb4_socket.hpp"

namespace usb4_rpc_peer {

inline bool required() {
    const char *mode = std::getenv(USB4_TRANSPORT_ENV);
    return mode && std::strcmp(mode, "usb4") == 0;
}

inline bool peer_allowed(int fd) {
    const char *address = std::getenv(USB4_ALLOWED_PEER_ENV);
    if (!address) return true;
    sockaddr_storage peer{};
    socklen_t length = sizeof(peer);
    if (getpeername(fd, reinterpret_cast<sockaddr *>(&peer), &length) != 0) {
        return false;
    }
    in_addr expected4{};
    if (inet_pton(AF_INET, address, &expected4) == 1) {
        if (peer.ss_family == AF_INET) {
            return reinterpret_cast<const sockaddr_in *>(&peer)->sin_addr.s_addr == expected4.s_addr;
        }
        if (peer.ss_family == AF_INET6) {
            const auto *v6 = &reinterpret_cast<const sockaddr_in6 *>(&peer)->sin6_addr;
            if (IN6_IS_ADDR_V4MAPPED(v6)) {
                return std::memcmp(v6->s6_addr + 12, &expected4.s_addr, 4) == 0;
            }
        }
        return false;
    }
    in6_addr expected6{};
    if (inet_pton(AF_INET6, address, &expected6) == 1 && peer.ss_family == AF_INET6) {
        const auto *v6 = &reinterpret_cast<const sockaddr_in6 *>(&peer)->sin6_addr;
        return std::memcmp(v6->s6_addr, expected6.s6_addr, 16) == 0;
    }
    return false;
}

class Stream {
    static constexpr std::array<char, 8> magic = {'U', 'M', 'A', '-', 'L', 'L', 'M', 2};
    std::unique_ptr<Usb4Socket> socket;

    static bool wait_fd(int fd, bool write, std::chrono::steady_clock::time_point deadline) {
        for (;;) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline) return false;
            const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
            pollfd pfd{};
            pfd.fd = fd;
            pfd.events = write ? POLLOUT : POLLIN;
            const int rc = ::poll(&pfd, 1, static_cast<int>(std::max<long long>(1, std::min<long long>(ms, 60000))));
            if (rc < 0 && errno == EINTR) continue;
            return rc > 0;
        }
    }

    static void exchange(int fd, std::array<char, 8> &header, bool write,
                         std::chrono::steady_clock::time_point deadline) {
        size_t offset = 0;
        while (offset < header.size()) {
            if (!wait_fd(fd, write, deadline)) {
                throw std::runtime_error("private bootstrap socket closed or timed out");
            }
            auto *data = header.data() + offset;
            const auto remaining = header.size() - offset;
#ifdef MSG_NOSIGNAL
            const int send_flags = MSG_NOSIGNAL;
#else
            const int send_flags = 0;
#endif
            const auto count = write ? ::send(fd, data, remaining, send_flags) : ::recv(fd, data, remaining, 0);
            if (count < 0 && errno == EINTR) continue;
            if (count <= 0) throw std::runtime_error("private bootstrap socket closed or timed out");
            offset += static_cast<size_t>(count);
        }
    }

public:
    Stream(int fd, bool server) {
        const char *path = std::getenv("USB4_RDMA_SOCKET");
        if (!path || !*path) throw std::runtime_error("USB4_RDMA_SOCKET is required");

#ifdef SO_NOSIGPIPE
        const int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);

        auto header = magic;
        if (!server) exchange(fd, header, true, deadline);
        exchange(fd, header, false, deadline);
        if (header != magic) throw std::runtime_error("incompatible USB4STREAM peer");
        if (server) exchange(fd, header, true, deadline);

        socket = Usb4Socket::bootstrap(fd, server);
        if (!socket) throw std::runtime_error("could not establish USB4STREAM connection");
        ::shutdown(fd, SHUT_RDWR);
    }

    Stream(const Stream &) = delete;
    Stream &operator=(const Stream &) = delete;
    Stream(Stream &&) = delete;
    Stream &operator=(Stream &&) = delete;

    bool send(const void *data, size_t size) { return socket->send(data, size); }
    bool recv(void *data, size_t size) { return socket->receive(data, size); }
    bool recv_command(uint8_t &command) { return socket->receive_after_idle(&command); }
    bool flush() { return socket->flush(); }
};

}  // namespace usb4_rpc_peer
