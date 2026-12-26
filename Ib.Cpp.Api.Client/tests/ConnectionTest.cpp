// Lifecycle and threading tests against an in-process fake TWS. No network or account needed.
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

namespace {
    bool readExact(const int fd, char *buffer, size_t size) {
        while (size > 0) {
            const ssize_t n = recv(fd, buffer, size, 0);
            if (n <= 0) return false;
            buffer += n;
            size -= static_cast<size_t>(n);
        }
        return true;
    }

    bool readFrame(const int fd, std::string &body) {
        char header[4];
        if (!readExact(fd, header, 4)) return false;
        body.resize(core::MessageFramer::readBigEndian32(header));
        return readExact(fd, body.data(), body.size());
    }

    void writeFrame(const int fd, const std::string &body) {
        std::string frame;
        core::MessageFramer::writeBigEndian32(frame, static_cast<uint32_t>(body.size()));
        frame += body;
        send(fd, frame.data(), frame.size(), MSG_NOSIGNAL);
    }

    void writeMessage(const int fd, const int baseMsgId, const google::protobuf::MessageLite &message) {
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

    void sendNextValidId(const int fd, const int orderId = 100) {
        protobuf::NextValidId msg;
        msg.set_orderid(orderId);
        writeMessage(fd, core::kInNextValidId, msg);
    }

    struct Recorder : observers::ConnectionObserver {
        std::atomic<int> closed{0};
        std::atomic<int> errors{0};
        std::function<void()> onAccounts;

        void onError(const protobuf::ErrorMessage &) override { ++errors; }
        void onConnectionClosed() override { ++closed; }
        void onManagedAccounts(const protobuf::ManagedAccounts &) override { if (onAccounts) onAccounts(); }
    };

    bool eventually(const std::function<bool()> &condition) {
        for (int i = 0; i < 300; ++i) {
            if (condition()) return true;
            std::this_thread::sleep_for(10ms);
        }
        return false;
    }

    void connectsAndReconnects() {
        const FakeTws server([](const int fd) { sendNextValidId(fd); });
        IbClient client;
        const auto recorder = std::make_shared<Recorder>();
        client.session().addObserver(recorder);
        for (int i = 0; i < 20; ++i) {
            CHECK(client.connect(server.options()));
            CHECK(client.isConnected());
            // The fake server always says 100; ids must still never repeat.
            CHECK(client.session().nextOrderId() == 100 + 2 * i);
            CHECK(client.session().nextOrderId() == 101 + 2 * i);
            client.disconnect();
            CHECK(!client.isConnected());
        }
        CHECK(recorder->closed == 20);
        CHECK(recorder->errors == 0);
    }

    void reconnectsAfterPeerDrop() {
        std::atomic sessions{0};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            if (++sessions == 1) {
                std::this_thread::sleep_for(100ms);
                shutdown(fd, SHUT_RDWR);
            }
        });
        IbClient client;
        const auto recorder = std::make_shared<Recorder>();
        client.session().addObserver(recorder);
        CHECK(client.connect(server.options()));
        CHECK(eventually([&] { return recorder->closed == 1; }));
        CHECK(!client.isConnected());
        CHECK(recorder->errors == 1);
        CHECK(client.connect(server.options()));
        CHECK(client.isConnected());
    }

    void callbackMayDisconnectButNotConnect() {
        std::atomic go{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            eventually([&] { return go.load(); });
            protobuf::ManagedAccounts accounts;
            accounts.set_accountslist("DU1");
            writeMessage(fd, core::kInManagedAccounts, accounts);
        });
        IbClient client;
        const auto recorder = std::make_shared<Recorder>();
        std::atomic rejected{false};
        recorder->onAccounts = [&] {
            rejected = !client.connect(server.options()).has_value();
            client.disconnect();
        };
        client.session().addObserver(recorder);
        CHECK(client.connect(server.options()));
        go = true;
        CHECK(eventually([&] { return recorder->closed == 1; }));
        CHECK(rejected);
        CHECK(!client.isConnected());
        CHECK(recorder->errors == 0);
        client.disconnect();
        CHECK(recorder->closed == 1);
    }

    void throwingObserverIsContained() {
        const FakeTws server([](const int fd) {
            const protobuf::ManagedAccounts accounts;
            writeMessage(fd, core::kInManagedAccounts, accounts);
            sendNextValidId(fd);
        });
        IbClient client;
        const auto bad = std::make_shared<Recorder>();
        bad->onAccounts = [] { throw std::runtime_error("expected by the test"); };
        client.session().addObserver(bad);
        CHECK(client.connect(server.options()));
    }

    void reportsConnectFailures() {
        {
            FakeTws server([](int) {}, core::kMaxClientVer, false);
            IbClient client;
            const auto result = client.connect(server.options());
            CHECK(!result && result.error().code == core::kErrSocketException);
        }
        {
            FakeTws server([](int) {}, core::kMinProtobufServerVer - 1);
            IbClient client;
            const auto result = client.connect(server.options());
            CHECK(!result && result.error().code == core::kErrUnsupportedVersion);
        }
        {
            FakeTws server([](int) {}); // never sends nextValidId
            IbClient client;
            auto options = server.options();
            options.readyTimeout = 200ms;
            CHECK(!client.connect(options));
            CHECK(!client.isConnected());
        }
    }

    void concurrentSendsKeepFramesWhole() {
        constexpr int kThreads = 8, kPerThread = 500;
        const std::string padding(2000, 'x');
        std::atomic good{0};
        FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            std::string body;
            while (good < kThreads * kPerThread && readFrame(fd, body)) {
                protobuf::StartApiRequest msg;
                CHECK(msg.ParseFromArray(body.data() + 4, static_cast<int>(body.size()) - 4));
                CHECK(msg.optionalcapabilities() == padding);
                ++good;
            }
        });
        core::MessageDispatcher dispatcher;
        session::SessionService session(dispatcher);
        core::Connection connection(dispatcher, session);
        CHECK(connection.connect(server.options()));

        std::vector<std::thread> threads;
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&] {
                protobuf::StartApiRequest msg; // any message will do
                msg.set_optionalcapabilities(padding);
                for (int i = 0; i < kPerThread; ++i) CHECK(connection.send(core::kOutStartApi, msg));
            });
        }
        for (auto &thread: threads) thread.join();
        CHECK(eventually([&] { return good == kThreads * kPerThread; }));
    }
}

int main() {
    connectsAndReconnects();
    reconnectsAfterPeerDrop();
    callbackMayDisconnectButNotConnect();
    throwingObserverIsContained();
    reportsConnectFailures();
    concurrentSendsKeepFramesWhole();
    std::cout << "all tests passed\n";
}
