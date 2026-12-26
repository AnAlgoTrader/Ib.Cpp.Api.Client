#include "core/SocketTransport.h"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include "core/MessageFramer.h"
#include "core/Protocol.h"

namespace core {
    namespace {
        // Non-blocking connect bounded by a timeout; leaves the socket in blocking mode.
        bool connectWithTimeout(const int fd, const addrinfo &address, const std::chrono::milliseconds timeout) {
            const int flags = fcntl(fd, F_GETFL, 0);
            if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
                return false;
            }

            if (connect(fd, address.ai_addr, address.ai_addrlen) != 0) {
                if (errno != EINPROGRESS) {
                    return false;
                }
                pollfd descriptor{.fd = fd, .events = POLLOUT, .revents = 0};
                int rc;
                do {
                    rc = poll(&descriptor, 1, static_cast<int>(timeout.count()));
                } while (rc < 0 && errno == EINTR);
                if (rc == 0) {
                    errno = ETIMEDOUT;
                    return false;
                }
                if (rc < 0) {
                    return false;
                }

                int socketError = 0;
                socklen_t length = sizeof(socketError);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &socketError, &length) != 0) {
                    return false;
                }
                if (socketError != 0) {
                    errno = socketError;
                    return false;
                }
            }
            return fcntl(fd, F_SETFL, flags) == 0;
        }

        void setTimeoutOption(const int fd, const int option, const std::chrono::milliseconds timeout) {
            const timeval value{
                .tv_sec = static_cast<time_t>(timeout.count() / 1000),
                .tv_usec = timeout.count() % 1000 * 1000
            };
            setsockopt(fd, SOL_SOCKET, option, &value, sizeof(value));
        }
    }

    SocketTransport::~SocketTransport() {
        close();
    }

    bool SocketTransport::open(const std::string &host, const int port, const std::chrono::milliseconds timeout,
                               std::string &error) {
        if (isOpen()) {
            error = "Socket is already open";
            return false;
        }

        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;

        addrinfo *result = nullptr;
        if (const int rc = getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &result); rc != 0) {
            error = std::string("Host resolution failed: ") + gai_strerror(rc);
            return false;
        }

        int socketFd = -1;
        int lastError = 0;
        for (const auto *entry = result; entry != nullptr; entry = entry->ai_next) {
            socketFd = socket(entry->ai_family, entry->ai_socktype, entry->ai_protocol);
            if (socketFd < 0) {
                lastError = errno;
                continue;
            }
            if (connectWithTimeout(socketFd, *entry, timeout)) {
                break;
            }
            lastError = errno;
            ::close(socketFd);
            socketFd = -1;
        }
        freeaddrinfo(result);

        if (socketFd < 0) {
            error = std::string("Could not connect to ") + host + ":" + std::to_string(port) + " (" +
                    std::strerror(lastError) + ")";
            return false;
        }

        // Order messages are small: send them immediately instead of waiting (Nagle).
        constexpr int enabled = 1;
        setsockopt(socketFd, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled));
        setsockopt(socketFd, SOL_SOCKET, SO_KEEPALIVE, &enabled, sizeof(enabled));

        fd_ = socketFd;
        return true;
    }

    void SocketTransport::shutdown() const {
        if (fd_ >= 0) {
            ::shutdown(fd_, SHUT_RDWR);
        }
    }

    void SocketTransport::close() {
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
    }

    bool SocketTransport::isOpen() const {
        return fd_ >= 0;
    }

    void SocketTransport::setReceiveTimeout(const std::chrono::milliseconds timeout) const {
        setTimeoutOption(fd_, SO_RCVTIMEO, timeout);
    }

    void SocketTransport::setSendTimeout(const std::chrono::milliseconds timeout) const {
        setTimeoutOption(fd_, SO_SNDTIMEO, timeout);
    }

    bool SocketTransport::sendAll(const std::string_view data, std::string &error) const {
        size_t sent = 0;
        while (sent < data.size()) {
            ssize_t n;
            do {
                n = send(fd_, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
            } while (n < 0 && errno == EINTR);

            if (n > 0) {
                sent += static_cast<size_t>(n);
            } else {
                error = std::string("Send failed: ") + (n == 0 ? "connection closed" : std::strerror(errno));
                return false;
            }
        }
        return true;
    }

    bool SocketTransport::receiveExact(char *buffer, const size_t size, std::string &error) const {
        size_t received = 0;
        while (received < size) {
            ssize_t n;
            do {
                n = recv(fd_, buffer + received, size - received, 0);
            } while (n < 0 && errno == EINTR);

            if (n > 0) {
                received += static_cast<size_t>(n);
            } else if (n == 0) {
                error = "Connection closed by peer";
                return false;
            } else {
                error = errno == EAGAIN || errno == EWOULDBLOCK
                            ? std::string("Receive timed out")
                            : std::string("Receive failed: ") + std::strerror(errno);
                return false;
            }
        }
        return true;
    }

    bool SocketTransport::receiveFrame(std::string &body, std::string &error) const {
        char header[kHeaderLen];
        if (!receiveExact(header, sizeof(header), error)) {
            return false;
        }

        int length = 0;
        if (!MessageFramer::readLength(std::string_view(header, sizeof(header)), length)) {
            error = "Invalid message length";
            return false;
        }

        body.resize(static_cast<size_t>(length));
        return receiveExact(body.data(), body.size(), error);
    }
}
