// Contract requests against the fake TWS: correlation, errors, timeouts, disconnects.
#include <vector>

#include "FakeTws.h"

#include "CancelContractData.pb.h"
#include "ContractData.pb.h"
#include "ContractDataEnd.pb.h"
#include "ContractDataRequest.pb.h"
#include "MarketRule.pb.h"
#include "MarketRuleRequest.pb.h"
#include "MatchingSymbolsRequest.pb.h"
#include "SecDefOptParameter.pb.h"
#include "SecDefOptParameterEnd.pb.h"
#include "SecDefOptParamsRequest.pb.h"
#include "SymbolSamples.pb.h"

using namespace fake;

namespace {
    struct Incoming {
        int id = 0;
        std::string payload;

        template<typename T>
        [[nodiscard]] T as() const {
            T message;
            CHECK(message.ParseFromString(payload));
            return message;
        }
    };

    bool next(const int fd, Incoming &in) {
        std::string body;
        if (!readFrame(fd, body)) return false;
        in.id = core::fromProtobufMsgId(static_cast<int>(core::MessageFramer::readBigEndian32(body.data())));
        in.payload = body.substr(4);
        return true;
    }

    void sendContract(const int fd, const int reqId, const int conId, const int msgId = core::kInContractData) {
        protobuf::ContractData data;
        data.set_reqid(reqId);
        data.mutable_contract()->set_conid(conId);
        writeMessage(fd, msgId, data);
    }

    void sendEnd(const int fd, const int reqId) {
        protobuf::ContractDataEnd end;
        end.set_reqid(reqId);
        writeMessage(fd, core::kInContractDataEnd, end);
    }

    protobuf::Contract stock(const std::string &symbol) {
        protobuf::Contract contract;
        contract.set_symbol(symbol);
        return contract;
    }

    struct Recorder : observers::ConnectionObserver {
        std::atomic<int> errors{0};
        std::function<void()> onAccounts;
        void onError(const protobuf::ErrorMessage &) override { ++errors; }
        void onManagedAccounts(const protobuf::ManagedAccounts &) override { if (onAccounts) onAccounts(); }
    };

    // Two requests in flight, replies interleaved and in the opposite order.
    void correlatesInterleavedReplies() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd);
            Incoming a, b;
            if (!next(fd, a) || !next(fd, b)) return;
            const int first = a.as<protobuf::ContractDataRequest>().reqid();
            const int second = b.as<protobuf::ContractDataRequest>().reqid();
            CHECK(first >= core::kFirstRequestId && first != second);
            sendContract(fd, second, 20);
            sendContract(fd, first, 10);
            sendContract(fd, second, 21, core::kInBondContractData);
            sendEnd(fd, second);
            sendEnd(fd, first);
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        const auto a = client.contracts().requestDetails(stock("A"));
        const auto b = client.contracts().requestDetails(stock("B"));
        CHECK(a.wait_for(2s) == std::future_status::ready && b.wait_for(2s) == std::future_status::ready);
        CHECK(a.get() && a.get()->size() == 1 && a.get()->front().contract().conid() == 10);
        CHECK(b.get() && b.get()->size() == 2);
    }

    void answersEveryQueryType() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd);
            Incoming in;
            CHECK(next(fd, in) && in.id == core::kOutMatchingSymbols);
            protobuf::SymbolSamples samples;
            samples.set_reqid(in.as<protobuf::MatchingSymbolsRequest>().reqid());
            samples.add_contractdescriptions()->mutable_contract()->set_symbol("AAPL");
            writeMessage(fd, core::kInSymbolSamples, samples);

            CHECK(next(fd, in) && in.id == core::kOutSecDefOptParams);
            const auto request = in.as<protobuf::SecDefOptParamsRequest>();
            protobuf::SecDefOptParameter parameter;
            parameter.set_reqid(request.reqid());
            parameter.add_strikes(100.0);
            writeMessage(fd, core::kInSecDefOptParameter, parameter);
            protobuf::SecDefOptParameterEnd end;
            end.set_reqid(request.reqid());
            writeMessage(fd, core::kInSecDefOptParameterEnd, end);

            CHECK(next(fd, in) && in.id == core::kOutMarketRule);
            protobuf::MarketRule rule;
            rule.set_marketruleid(in.as<protobuf::MarketRuleRequest>().marketruleid());
            rule.add_priceincrements()->set_increment(0.01);
            writeMessage(fd, core::kInMarketRule, rule);
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        const auto symbols = client.contracts().matchingSymbols("AAP");
        CHECK(symbols && symbols->size() == 1);
        const auto options = client.contracts().optionParameters("AAPL", "STK", 265598);
        CHECK(options && options->size() == 1 && options->front().strikes(0) == 100.0);
        const auto rule = client.contracts().marketRule(26);
        CHECK(rule && rule->size() == 1);
    }

    void reportsErrorsTimeoutsAndDisconnects() {
        std::atomic cancelled{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            Incoming in;
            CHECK(next(fd, in));
            protobuf::ErrorMessage error;
            error.set_id(in.as<protobuf::ContractDataRequest>().reqid());
            error.set_errorcode(200);
            error.set_errormsg("No security definition has been found");
            writeMessage(fd, core::kInErrorMsg, error);

            CHECK(next(fd, in)); // never answered
            CHECK(next(fd, in) && in.id == core::kOutCancelContractData);
            cancelled = true;

            CHECK(next(fd, in)); // dropped
            shutdown(fd, SHUT_RDWR);
        });
        IbClient client;
        const auto recorder = std::make_shared<Recorder>();
        client.session().addObserver(recorder);
        CHECK(client.connect(server.options()));

        const auto unknown = client.contracts().details(stock("NOPE"));
        CHECK(!unknown && unknown.error().code == 200);
        CHECK(recorder->errors == 0); // went to the caller

        const auto slow = client.contracts().details(stock("SLOW"), 100ms);
        CHECK(!slow && slow.error().code == core::kErrTimeout);
        CHECK(eventually([&] { return cancelled.load(); }));

        const auto dropped = client.contracts().details(stock("DROP"));
        CHECK(!dropped && dropped.error().code == core::kErrNotConnected);

        const auto offline = client.contracts().details(stock("OFF"));
        CHECK(!offline && offline.error().code == core::kErrNotConnected);
    }

    void blockingCallFromCallbackFailsFast() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd);
            writeMessage(fd, core::kInManagedAccounts, protobuf::ManagedAccounts{});
        });
        IbClient client;
        const auto recorder = std::make_shared<Recorder>();
        std::atomic code{0};
        recorder->onAccounts = [&] {
            if (const auto result = client.contracts().details(stock("A")); !result) code = result.error().code;
        };
        client.session().addObserver(recorder);
        CHECK(client.connect(server.options()));
        CHECK(eventually([&] { return code == core::kErrCalledFromCallback; }));
    }
}

int main() {
    correlatesInterleavedReplies();
    answersEveryQueryType();
    reportsErrorsTimeoutsAndDisconnects();
    blockingCallFromCallbackFailsFast();
    std::cout << "all tests passed\n";
}
