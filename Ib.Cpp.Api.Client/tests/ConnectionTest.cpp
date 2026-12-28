// Lifecycle and threading tests against an in-process fake TWS. No network or account needed.
#include <stdexcept>
#include <vector>

#include "FakeTws.h"

using namespace fake;

namespace {
    struct Recorder : observers::ConnectionObserver {
        std::atomic<int> closed{0};
        std::atomic<int> errors{0};
        std::function<void()> onAccounts;

        void onError(const protobuf::ErrorMessage &) override { ++errors; }
        void onConnectionClosed() override { ++closed; }
        void onManagedAccounts(const protobuf::ManagedAccounts &) override { if (onAccounts) onAccounts(); }
    };

    void connectsAndReconnects() {
        const FakeTws server([](const int fd) { sendNextValidId(fd); });
        IbClient client;
        const auto recorder = std::make_shared<Recorder>();
        client.session().addObserver(recorder);
        for (int i = 0; i < 20; ++i) {
            CHECK(client.connect(server.options()));
            CHECK(client.isConnected());
            client.disconnect();
            CHECK(!client.isConnected());
        }
        CHECK(recorder->closed == 20);
        CHECK(recorder->errors == 0);
    }

    void asksForOrderIds() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd, 100);
            std::string body;
            CHECK(readFrame(fd, body));
            CHECK(core::fromProtobufMsgId(static_cast<int>(core::MessageFramer::readBigEndian32(body.data()))) ==
                  core::kOutReqIds);
            sendNextValidId(fd, 105);
            CHECK(readFrame(fd, body)); // answered only after the next request
            CHECK(readFrame(fd, body));
            sendNextValidId(fd, 106);
            sendNextValidId(fd, 107);
            CHECK(readFrame(fd, body)); // never answered
            shutdown(fd, SHUT_RDWR);
        });
        IbClient client;
        CHECK(!client.session().nextOrderId()); // not connected
        CHECK(client.connect(server.options()));
        const auto first = client.session().nextOrderId();
        CHECK(first && *first == 105);
        // The late reply to a timed out request is not handed to the next one.
        const auto late = client.session().nextOrderId(50ms);
        CHECK(!late && late.error().code == core::kErrTimeout);
        const auto next = client.session().nextOrderId();
        CHECK(next && *next == 107);
        const auto dropped = client.session().nextOrderId();
        CHECK(!dropped && dropped.error().code == core::kErrNotConnected);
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
        const FakeTws server([&](const int fd) {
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
    asksForOrderIds();
    reconnectsAfterPeerDrop();
    callbackMayDisconnectButNotConnect();
    throwingObserverIsContained();
    reportsConnectFailures();
    concurrentSendsKeepFramesWhole();
    std::cout << "all tests passed\n";
}
