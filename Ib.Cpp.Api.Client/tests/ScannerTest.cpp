// Market scanner against the fake TWS.
#include <atomic>

#include "FakeTws.h"

#include "CancelScannerSubscription.pb.h"
#include "ScannerParametersRequest.pb.h"
#include "ScannerSubscriptionRequest.pb.h"

using namespace fake;

namespace {
    template<typename T>
    T expect(const int fd, const int msgId) {
        std::string body;
        CHECK(readFrame(fd, body));
        CHECK(core::fromProtobufMsgId(static_cast<int>(core::MessageFramer::readBigEndian32(body.data()))) == msgId);
        T message;
        CHECK(message.ParseFromString(body.substr(4)));
        return message;
    }

    int expectSubscription(const int fd) {
        const auto request = expect<protobuf::ScannerSubscriptionRequest>(fd, core::kOutScannerSubscription);
        CHECK(request.scannersubscription().scancode() == "TOP_PERC_GAIN");
        return request.reqid();
    }

    void sendData(const int fd, const int reqId) {
        protobuf::ScannerData data;
        data.set_reqid(reqId);
        data.add_scannerdataelement()->set_rank(0);
        writeMessage(fd, core::kInScannerData, data);
    }

    void sendError(const int fd, const int reqId) {
        protobuf::ErrorMessage error;
        error.set_id(reqId);
        error.set_errorcode(162);
        writeMessage(fd, core::kInErrorMsg, error);
    }

    void expectCancel(const int fd, const int reqId) {
        CHECK(expect<protobuf::CancelScannerSubscription>(fd, core::kOutCancelScannerSubscription).reqid() == reqId);
    }

    struct Recorder : scanner::ScannerObserver {
        std::atomic<int> data{0}, error{0};
        void onData(const protobuf::ScannerData &) override { ++data; }
        void onError(const core::RequestError &e) override { error = e.code; }
    };

    void scans() {
        std::atomic done{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            expect<protobuf::ScannerParametersRequest>(fd, core::kOutScannerParameters);
            protobuf::ScannerParameters parameters;
            parameters.set_xml("<xml/>");
            writeMessage(fd, core::kInScannerParameters, parameters);

            int reqId = expectSubscription(fd);
            sendData(fd, reqId);
            expectCancel(fd, reqId);

            sendError(fd, expectSubscription(fd));
            expectCancel(fd, expectSubscription(fd)); // timed out

            reqId = expectSubscription(fd);
            sendData(fd, reqId);
            sendData(fd, reqId);
            expectCancel(fd, reqId);

            sendError(fd, expectSubscription(fd));
            expectSubscription(fd);
            done = true;
            shutdown(fd, SHUT_RDWR);
        });
        IbClient client;
        auto &scanner = client.scanner();
        protobuf::ScannerSubscription subscription;
        subscription.set_scancode("TOP_PERC_GAIN");
        CHECK(!scanner.scan(subscription)); // not connected
        CHECK(client.connect(server.options()));

        const auto parameters = scanner.parameters();
        CHECK(parameters && parameters->xml() == "<xml/>");
        const auto result = scanner.scan(subscription);
        CHECK(result && result->scannerdataelement_size() == 1);
        const auto refused = scanner.scan(subscription);
        CHECK(!refused && refused.error().code == 162);
        const auto late = scanner.scan(subscription, 50ms);
        CHECK(!late && late.error().code == core::kErrTimeout);

        const auto live = std::make_shared<Recorder>();
        const auto id = scanner.subscribe(live, subscription);
        CHECK(id);
        CHECK(eventually([&] { return live->data == 2; }));
        scanner.unsubscribe(*id);

        const auto rejected = std::make_shared<Recorder>();
        CHECK(scanner.subscribe(rejected, subscription));
        CHECK(eventually([&] { return rejected->error == 162; }));

        const auto dropped = std::make_shared<Recorder>();
        CHECK(scanner.subscribe(dropped, subscription));
        CHECK(eventually([&] { return dropped->error == core::kErrNotConnected; }));
        CHECK(done);
    }
}

int main() {
    scans();
    std::cout << "all tests passed\n";
}
