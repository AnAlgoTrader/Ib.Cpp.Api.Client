// Account and portfolio requests against the fake TWS.
#include <atomic>

#include "FakeTws.h"

#include "AccountDataEnd.pb.h"
#include "AccountDataRequest.pb.h"
#include "AccountSummaryEnd.pb.h"
#include "AccountSummaryRequest.pb.h"
#include "AccountUpdateMultiEnd.pb.h"
#include "AccountUpdatesMultiRequest.pb.h"
#include "CancelAccountSummary.pb.h"
#include "CancelAccountUpdatesMulti.pb.h"
#include "CancelPnL.pb.h"
#include "CancelPnLSingle.pb.h"
#include "CancelPositions.pb.h"
#include "CancelPositionsMulti.pb.h"
#include "PnLRequest.pb.h"
#include "PnLSingleRequest.pb.h"
#include "PositionEnd.pb.h"
#include "PositionMultiEnd.pb.h"
#include "PositionsMultiRequest.pb.h"
#include "PositionsRequest.pb.h"

using namespace fake;

namespace {
    // Reads one request, checks its message id and returns it decoded.
    template<typename T>
    T expect(const int fd, const int msgId) {
        std::string body;
        CHECK(readFrame(fd, body));
        CHECK(core::fromProtobufMsgId(static_cast<int>(core::MessageFramer::readBigEndian32(body.data()))) == msgId);
        T message;
        CHECK(message.ParseFromString(body.substr(4)));
        return message;
    }

    template<typename T>
    void reply(const int fd, const int msgId, const int reqId) {
        T message;
        message.set_reqid(reqId);
        writeMessage(fd, msgId, message);
    }

    void sendPositions(const int fd) {
        protobuf::Position position;
        position.set_account("DU1");
        position.mutable_contract()->set_conid(1);
        writeMessage(fd, core::kInPosition, position);
        writeMessage(fd, core::kInPosition, position); // repeated: must not be listed twice
        writeMessage(fd, core::kInPositionEnd, protobuf::PositionEnd{});
    }

    void sendPortfolio(const int fd, const std::string &account) {
        protobuf::AccountValue value;
        value.set_key("NetLiquidation");
        value.set_accountname(account);
        writeMessage(fd, core::kInAccountValue, value);
        protobuf::PortfolioValue holding;
        holding.set_accountname(account);
        writeMessage(fd, core::kInPortfolioValue, holding);
        protobuf::AccountUpdateTime time;
        time.set_timestamp("01:28");
        writeMessage(fd, core::kInAccountUpdateTime, time);
        protobuf::AccountDataEnd end;
        end.set_accountname(account);
        writeMessage(fd, core::kInAccountDataEnd, end);
    }

    void answersOneOffQueries() {
        std::atomic done{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);

            const auto summary = expect<protobuf::AccountSummaryRequest>(fd, core::kOutAccountSummary);
            CHECK(summary.group() == "All");
            reply<protobuf::AccountSummary>(fd, core::kInAccountSummary, summary.reqid());
            reply<protobuf::AccountSummaryEnd>(fd, core::kInAccountSummaryEnd, summary.reqid());
            expect<protobuf::CancelAccountSummary>(fd, core::kOutCancelAccountSummary);

            const auto data = expect<protobuf::AccountDataRequest>(fd, core::kOutAccountData);
            CHECK(data.subscribe() && data.acctcode() == "DU1");
            sendPortfolio(fd, "OTHER"); // leftovers of another account are ignored
            sendPortfolio(fd, "DU1");
            CHECK(!expect<protobuf::AccountDataRequest>(fd, core::kOutAccountData).subscribe());

            expect<protobuf::PositionsRequest>(fd, core::kOutPositions);
            sendPositions(fd);
            expect<protobuf::CancelPositions>(fd, core::kOutCancelPositions);

            const auto multi = expect<protobuf::PositionsMultiRequest>(fd, core::kOutPositionsMulti);
            reply<protobuf::PositionMulti>(fd, core::kInPositionMulti, multi.reqid());
            reply<protobuf::PositionMultiEnd>(fd, core::kInPositionMultiEnd, multi.reqid());
            expect<protobuf::CancelPositionsMulti>(fd, core::kOutCancelPositionsMulti);

            const auto values = expect<protobuf::AccountUpdatesMultiRequest>(fd, core::kOutAccountUpdatesMulti);
            reply<protobuf::AccountUpdateMulti>(fd, core::kInAccountUpdateMulti, values.reqid());
            reply<protobuf::AccountUpdateMultiEnd>(fd, core::kInAccountUpdateMultiEnd, values.reqid());
            expect<protobuf::CancelAccountUpdatesMulti>(fd, core::kOutCancelAccountUpdatesMulti);
            done = true;
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        auto &account = client.account();

        const auto summary = account.summary();
        CHECK(summary && summary->size() == 1);
        const auto portfolio = account.portfolio("DU1");
        CHECK(portfolio && portfolio->values.size() == 1 && portfolio->positions.size() == 1);
        CHECK(portfolio->updateTime == "01:28");
        const auto positions = account.positions();
        CHECK(positions && positions->size() == 1);
        const auto held = account.accountPositions("DU1");
        CHECK(held && held->size() == 1);
        const auto values = account.accountValues("DU1");
        CHECK(values && values->size() == 1);
        CHECK(eventually([&] { return done.load(); }));
    }

    struct Positions : account::PositionObserver {
        std::atomic<int> count{0}, ends{0}, error{0};
        void onPosition(const protobuf::Position &) override { ++count; }
        void onEnd() override { ++ends; }
        void onError(const core::RequestError &e) override { error = e.code; }
    };

    struct PnL : account::PnLObserver {
        std::atomic<int> count{0}, error{0};
        void onPnL(const protobuf::PnL &) override { ++count; }
        void onError(const core::RequestError &e) override { error = e.code; }
    };

    struct PositionPnL : account::PositionPnLObserver {
        std::atomic<int> count{0};
        void onPnL(const protobuf::PnLSingle &) override { ++count; }
    };

    void streamsUntilUnsubscribedRejectedOrDisconnected() {
        std::atomic cancelled{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            expect<protobuf::PositionsRequest>(fd, core::kOutPositions);
            sendPositions(fd);
            expect<protobuf::CancelPositions>(fd, core::kOutCancelPositions);

            const auto pnl = expect<protobuf::PnLRequest>(fd, core::kOutPnL);
            reply<protobuf::PnL>(fd, core::kInPnL, pnl.reqid());
            expect<protobuf::CancelPnL>(fd, core::kOutCancelPnL);

            const auto single = expect<protobuf::PnLSingleRequest>(fd, core::kOutPnLSingle);
            CHECK(single.conid() == 7);
            reply<protobuf::PnLSingle>(fd, core::kInPnLSingle, single.reqid());
            expect<protobuf::CancelPnLSingle>(fd, core::kOutCancelPnLSingle);
            cancelled = true;

            protobuf::ErrorMessage error;
            error.set_id(expect<protobuf::PnLRequest>(fd, core::kOutPnL).reqid());
            error.set_errorcode(321);
            writeMessage(fd, core::kInErrorMsg, error);

            expect<protobuf::PositionsRequest>(fd, core::kOutPositions);
            shutdown(fd, SHUT_RDWR);
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        auto &account = client.account();

        const auto live = std::make_shared<Positions>();
        CHECK(account.subscribePositions(live));
        CHECK(!account.subscribePositions(live)); // one feed
        const auto busy = account.positions();
        CHECK(!busy && busy.error().code == core::kErrInvalidArgument);
        CHECK(eventually([&] { return live->count == 2 && live->ends == 1; }));
        account.unsubscribePositions();

        const auto pnl = std::make_shared<PnL>();
        const auto id = account.subscribePnL(pnl, "DU1");
        CHECK(id);
        CHECK(eventually([&] { return pnl->count == 1; }));
        account.unsubscribePnL(*id);

        const auto single = std::make_shared<PositionPnL>();
        const auto singleId = account.subscribePositionPnL(single, "DU1", 7);
        CHECK(singleId);
        CHECK(eventually([&] { return single->count == 1; }));
        account.unsubscribePositionPnL(*singleId);
        CHECK(eventually([&] { return cancelled.load(); }));

        const auto rejected = std::make_shared<PnL>();
        CHECK(account.subscribePnL(rejected, "NOPE"));
        CHECK(eventually([&] { return rejected->error == 321; }));

        const auto dropped = std::make_shared<Positions>();
        CHECK(account.subscribePositions(dropped));
        CHECK(eventually([&] { return dropped->error == core::kErrNotConnected; }));
        CHECK(live->error == 0);
        CHECK(!account.subscribePositions(dropped));
    }
}

int main() {
    answersOneOffQueries();
    streamsUntilUnsubscribedRejectedOrDisconnected();
    std::cout << "all tests passed\n";
}
