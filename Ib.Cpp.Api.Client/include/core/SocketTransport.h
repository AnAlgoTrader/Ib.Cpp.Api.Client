#pragma once

#include <chrono>
#include <string>
#include <string_view>

namespace core {
    // POSIX TCP transport with v100+ 4-byte length-prefixed framing.
    //
    // Not self-synchronizing. The owner (core::Connection) guarantees that open() and
    // close() never run while another thread uses the socket. shutdown() is the way to
    // wake a thread blocked in send/receive; it never releases the descriptor.
    class SocketTransport {
    public:
        SocketTransport() = default;

        ~SocketTransport();

        SocketTransport(const SocketTransport &) = delete;

        SocketTransport &operator=(const SocketTransport &) = delete;

        bool open(const std::string &host, int port, std::chrono::milliseconds timeout, std::string &error);

        void shutdown() const;

        void close();

        [[nodiscard]] bool isOpen() const;

        // Zero means block forever.
        void setReceiveTimeout(std::chrono::milliseconds timeout) const;

        void setSendTimeout(std::chrono::milliseconds timeout) const;

        bool sendAll(std::string_view data, std::string &error) const;

        bool receiveFrame(std::string &body, std::string &error) const;

    private:
        bool receiveExact(char *buffer, size_t size, std::string &error) const;

        int fd_ = -1;
    };
}
