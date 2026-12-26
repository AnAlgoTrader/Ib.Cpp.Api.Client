#pragma once

// In-process fake TWS shared by the tests.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "IbClient.h"
#include "StartApiRequest.pb.h"
#include "core/MessageFramer.h"
#include "core/Protocol.h"

using namespace std::chrono_literals;

#define CHECK(condition) \
    do { if (!(condition)) { std::cerr << "FAILED line " << __LINE__ << ": " #condition "\n"; std::exit(1); } } while (false)

namespace fake {
    using namespace std::chrono_literals;

    inline bool readExact(const int fd, char *buffer, size_t size) {
        while (size > 0) {
            const ssize_t n = recv(fd, buffer, size, 0);
            if (n <= 0) return false;
            buffer += n;
            size -= static_cast<size_t>(n);
        }
        return true;
    }

    inline bool readFrame(const int fd, std::string &body) {
        char header[4];
        if (!readExact(fd, header, 4)) return false;
        body.resize(core::MessageFramer::readBigEndian32(header));
        return readExact(fd, body.data(), body.size());
    }

    inline void writeFrame(const int fd, const std::string &body) {
        std::string frame;
        core::MessageFramer::writeBigEndian32(frame, static_cast<uint32_t>(body.size()));
        frame += body;
        send(fd, frame.data(), frame.size(), MSG_NOSIGNAL);
    }

    inline void writeMessage(const int fd, const int baseMsgId, const google::protobuf::MessageLite &message) {
        const std::string frame =
                core::MessageFramer::buildProtobufRequest(baseMsgId, message.SerializeAsString());
        send(fd, frame.data(), frame.size(), MSG_NOSIGNAL);
    }

    // Serves one client at a time. `script` runs after the ack and StartApi.
    class FakeTws {
    public:
        using Script = std::function<void(int fd)>;

        explicit FakeTws(Script script, const int serverVersion = core::kMaxClientVer, const bool sendAck = true)
            : script_(std::move(script)) {
            listener_ = socket(AF_INET, SOCK_STREAM, 0);
            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            CHECK(bind(listener_, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0);
            CHECK(listen(listener_, 4) == 0);
            socklen_t length = sizeof(address);
            getsockname(listener_, reinterpret_cast<sockaddr *>(&address), &length);
            port_ = ntohs(address.sin_port);

            thread_ = std::thread([this, serverVersion, sendAck] {
                while (true) {
                    const int fd = accept(listener_, nullptr, nullptr);
                    if (fd < 0) return;
                    serve(fd, serverVersion, sendAck);
                    close(fd);
                }
            });
        }

        ~FakeTws() {
            shutdown(listener_, SHUT_RDWR);
            thread_.join();
            close(listener_);
        }

        [[nodiscard]] ConnectionOptions options() const {
            ConnectionOptions options;
            options.port = port_;
            options.handshakeTimeout = 500ms;
            options.readyTimeout = 2000ms;
            return options;
        }

    private:
        void serve(const int fd, const int serverVersion, const bool sendAck) const {
            char prefix[4];
            std::string body;
            if (!readExact(fd, prefix, 4) || !readFrame(fd, body)) return; // "API\0" + versions
            if (sendAck) {
                std::string ack = std::to_string(serverVersion);
                ack += '\0';
                ack += "20261226 14:00:00 CET";
                ack += '\0';
                writeFrame(fd, ack);
                if (!readFrame(fd, body)) return; // StartApi
                script_(fd);
            }
            while (readFrame(fd, body)) {
            }
        }

        Script script_;
        int listener_ = -1;
        int port_ = 0;
        std::thread thread_;
    };

    inline void sendNextValidId(const int fd, const int orderId = 100) {
        protobuf::NextValidId msg;
        msg.set_orderid(orderId);
        writeMessage(fd, core::kInNextValidId, msg);
    }

    inline bool eventually(const std::function<bool()> &condition) {
        for (int i = 0; i < 300; ++i) {
            if (condition()) return true;
            std::this_thread::sleep_for(10ms);
        }
        return false;
    }
}
