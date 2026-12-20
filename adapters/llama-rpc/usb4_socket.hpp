#pragma once

#include "usb4_rpc.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <thread>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>

class Usb4Socket {
public:
    static bool enabled() {
        const char *value = std::getenv("GGML_RPC_USB4");
        return value && std::strcmp(value, "1") == 0;
    }

    static std::unique_ptr<Usb4Socket> bootstrap(int fd, bool server) {
        static constexpr std::array<uint8_t, 4> magic{'U', '4', 'R', '2'};
        std::array<uint8_t, magic.size() + USB4_RPC_HANDLE_BYTES> wire{};
#ifdef SO_NOSIGPIPE
        const int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        Usb4RpcConnection *connection = nullptr;
        if (server) {
            using Listener = std::unique_ptr<Usb4RpcListener, decltype(&usb4_rpc_close_listener)>;
            Listener listener(usb4_rpc_listen(nullptr), usb4_rpc_close_listener);
            std::copy(magic.begin(), magic.end(), wire.begin());
            if (listener && usb4_rpc_listener_handle(listener.get(), wire.data() + magic.size()) &&
                transfer(fd, wire.data(), wire.size(), true, deadline)) {
                connection = usb4_rpc_accept(listener.get());
            }
        } else if (transfer(fd, wire.data(), wire.size(), false, deadline) &&
                   std::equal(magic.begin(), magic.end(), wire.begin())) {
            connection = usb4_rpc_connect(nullptr, wire.data() + magic.size());
        }
        return connection ? std::unique_ptr<Usb4Socket>(new Usb4Socket(connection)) : nullptr;
    }

    Usb4Socket(const Usb4Socket &) = delete;
    Usb4Socket &operator=(const Usb4Socket &) = delete;
    Usb4Socket(Usb4Socket &&) = delete;
    Usb4Socket &operator=(Usb4Socket &&) = delete;

    ~Usb4Socket() {
        if (transaction) {
            usb4_rpc_end(transaction, false);
        }
        usb4_rpc_close(connection);
    }

    bool send(const void *data, size_t size) {
        std::unique_lock<std::mutex> guard(mutex);
        if (!acquire(guard)) {
            return false;
        }
        auto *active = transaction;
        const auto *bytes = static_cast<const uint8_t *>(data);
        guard.unlock();
        const bool ok = usb4_rpc_stage_send(active, bytes, size);
        guard.lock();
        return ok || finish(false);
    }

    bool receive(void *data, size_t size) {
        return receive_impl(data, size, false);
    }

    bool receive_after_idle(void *data) {
        return receive_impl(data, 1, true);
    }

    bool flush() {
        std::unique_lock<std::mutex> guard(mutex);
        if (!wait(guard)) {
            return false;
        }
        if (!transaction) {
            return true;
        }
        auto *active = transaction;
        guard.unlock();
        const bool ok = usb4_rpc_flush(active);
        guard.lock();
        return finish(ok);
    }

private:
    explicit Usb4Socket(Usb4RpcConnection *conn) : connection(conn) {}

    static bool wait_fd(int fd, bool sending, std::chrono::steady_clock::time_point deadline) {
        for (;;) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                return false;
            }
            const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
            pollfd pfd{};
            pfd.fd = fd;
            pfd.events = sending ? POLLOUT : POLLIN;
            const int rc = ::poll(&pfd, 1, static_cast<int>(std::max<long long>(1, std::min<long long>(ms, 60000))));
            if (rc < 0 && errno == EINTR) {
                continue;
            }
            return rc > 0;
        }
    }

    static bool transfer(int fd, uint8_t *data, size_t len, bool sending,
                         std::chrono::steady_clock::time_point deadline) {
        while (len) {
            if (!wait_fd(fd, sending, deadline)) {
                return false;
            }
#ifdef MSG_NOSIGNAL
            const int send_flags = MSG_NOSIGNAL;
#else
            const int send_flags = 0;
#endif
            const ssize_t result = sending ? ::send(fd, data, len, send_flags) : ::recv(fd, data, len, 0);
            if (result < 0 && errno == EINTR) {
                continue;
            }
            if (result <= 0) {
                return false;
            }
            data += result;
            len -= static_cast<size_t>(result);
        }
        return true;
    }

    bool receive_impl(void *data, size_t size, bool allow_idle) {
        std::unique_lock<std::mutex> guard(mutex);
        if (!acquire(guard)) {
            return false;
        }
        auto *active = transaction;
        auto *bytes = static_cast<uint8_t *>(data);
        guard.unlock();
        const bool received = allow_idle ? usb4_rpc_recv_after_idle(active, bytes)
                                         : usb4_rpc_recv_exact(active, bytes, size);
        guard.lock();
        return finish(received);
    }

    bool wait(std::unique_lock<std::mutex> &guard) {
        if (failed || !transaction || owner == std::this_thread::get_id()) {
            return !failed;
        }
        const bool ok = ready.wait_for(guard, std::chrono::seconds(30), [&] {
            return failed || !transaction || owner == std::this_thread::get_id();
        });
        return ok && !failed;
    }

    bool acquire(std::unique_lock<std::mutex> &guard) {
        if (!wait(guard)) {
            return false;
        }
        if (!transaction) {
            transaction = usb4_rpc_begin(connection);
            if (!transaction) {
                failed = true;
                ready.notify_all();
                return false;
            }
            owner = std::this_thread::get_id();
        }
        return true;
    }

    bool finish(bool ok) {
        const bool committed = usb4_rpc_end(transaction, ok);
        transaction = nullptr;
        failed = !ok || !committed;
        ready.notify_all();
        return !failed;
    }

    Usb4RpcConnection *connection;
    Usb4RpcTransaction *transaction = nullptr;
    std::mutex mutex;
    std::condition_variable ready;
    std::thread::id owner;
    bool failed = false;
};
