// Historical data requests against the fake TWS.
#include <atomic>

#include "FakeTws.h"

#include "CancelHistoricalData.pb.h"
#include "HeadTimestamp.pb.h"
#include "HeadTimestampRequest.pb.h"
#include "HistogramData.pb.h"
#include "HistogramDataRequest.pb.h"
#include "HistoricalData.pb.h"
#include "HistoricalDataEnd.pb.h"
#include "HistoricalDataRequest.pb.h"
#include "HistoricalDataUpdate.pb.h"
#include "HistoricalTicks.pb.h"
#include "HistoricalTicksBidAsk.pb.h"
#include "HistoricalTicksLast.pb.h"
#include "HistoricalTicksRequest.pb.h"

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

    void sendBars(const int fd, const int reqId) {
        protobuf::HistoricalData data;
        data.set_reqid(reqId);
        data.add_historicaldatabars()->set_date("first");
        data.add_historicaldatabars()->set_date("second");
        writeMessage(fd, core::kInHistoricalData, data);
        protobuf::HistoricalDataEnd end;
        end.set_reqid(reqId);
        end.set_startdatestr("from");
        end.set_enddatestr("to");
        writeMessage(fd, core::kInHistoricalDataEnd, end);
    }

    void sendError(const int fd, const int reqId, const int code) {
        protobuf::ErrorMessage error;
        error.set_id(reqId);
        error.set_errorcode(code);
        error.set_errormsg("test");
        writeMessage(fd, core::kInErrorMsg, error);
    }

    void answersEveryQueryType() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd);

            const auto bars = expect<protobuf::HistoricalDataRequest>(fd, core::kOutHistoricalData);
            CHECK(bars.whattoshow() == "TRADES" && !bars.keepuptodate() && !bars.has_enddatetime());
            sendError(fd, bars.reqid(), 2174); // a warning must not fail the request
            sendBars(fd, bars.reqid());

            const auto head = expect<protobuf::HeadTimestampRequest>(fd, core::kOutHeadTimestamp);
            protobuf::HeadTimestamp timestamp;
            timestamp.set_reqid(head.reqid());
            timestamp.set_headtimestamp("19801212-14:30:00");
            writeMessage(fd, core::kInHeadTimestamp, timestamp);

            auto ticks = expect<protobuf::HistoricalTicksRequest>(fd, core::kOutHistoricalTicks);
            CHECK(ticks.whattoshow() == "MIDPOINT");
            protobuf::HistoricalTicks midpoint;
            midpoint.set_reqid(ticks.reqid());
            midpoint.add_historicalticks()->set_price(1.0);
            writeMessage(fd, core::kInHistoricalTicks, midpoint);
            midpoint.set_isdone(true);
            writeMessage(fd, core::kInHistoricalTicks, midpoint);

            ticks = expect<protobuf::HistoricalTicksRequest>(fd, core::kOutHistoricalTicks);
            CHECK(ticks.whattoshow() == "BID_ASK");
            protobuf::HistoricalTicksBidAsk bidAsk;
            bidAsk.set_reqid(ticks.reqid());
            bidAsk.add_historicalticksbidask()->set_pricebid(1.0);
            bidAsk.set_isdone(true);
            writeMessage(fd, core::kInHistoricalTicksBidAsk, bidAsk);

            ticks = expect<protobuf::HistoricalTicksRequest>(fd, core::kOutHistoricalTicks);
            CHECK(ticks.whattoshow() == "TRADES");
            protobuf::HistoricalTicksLast trades;
            trades.set_reqid(ticks.reqid());
            trades.add_historicaltickslast()->set_price(2.0);
            trades.set_isdone(true);
            writeMessage(fd, core::kInHistoricalTicksLast, trades);

            const auto histogram = expect<protobuf::HistogramDataRequest>(fd, core::kOutHistogramData);
            protobuf::HistogramData entries;
            entries.set_reqid(histogram.reqid());
            entries.add_histogramdataentries()->set_price(3.0);
            writeMessage(fd, core::kInHistogramData, entries);

            const auto schedule = expect<protobuf::HistoricalDataRequest>(fd, core::kOutHistoricalData);
            CHECK(schedule.whattoshow() == "SCHEDULE" && schedule.barsizesetting() == "1 day");
            protobuf::HistoricalSchedule sessions;
            sessions.set_reqid(schedule.reqid());
            sessions.set_timezone("US/Eastern");
            sessions.add_historicalsessions();
            writeMessage(fd, core::kInHistoricalSchedule, sessions);
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        auto &history = client.history();

        const auto bars = history.bars({});
        CHECK(bars && bars->bars.size() == 2 && bars->startDateTime == "from" && bars->endDateTime == "to");
        const auto head = history.headTimestamp({});
        CHECK(head && *head == "19801212-14:30:00");
        const auto midpoint = history.midpointTicks({});
        CHECK(midpoint && midpoint->size() == 2);
        const auto bidAsk = history.bidAskTicks({});
        CHECK(bidAsk && bidAsk->size() == 1);
        const auto trades = history.tradeTicks({});
        CHECK(trades && trades->size() == 1);
        const auto histogram = history.histogram({});
        CHECK(histogram && histogram->size() == 1);
        const auto schedule = history.schedule({});
        CHECK(schedule && schedule->timezone() == "US/Eastern" && schedule->historicalsessions_size() == 1);
    }

    struct Recorder : history::BarObserver {
        std::atomic<int> bars{0}, updates{0}, error{0};
        void onHistory(const history::BarSeries &series) override { bars = static_cast<int>(series.bars.size()); }
        void onBarUpdate(const protobuf::HistoricalDataBar &) override { ++updates; }
        void onError(const core::RequestError &e) override { error = e.code; }
    };

    void streamsUntilUnsubscribedRejectedOrDisconnected() {
        std::atomic cancelled{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            const auto first = expect<protobuf::HistoricalDataRequest>(fd, core::kOutHistoricalData);
            CHECK(first.keepuptodate() && !first.has_enddatetime());
            sendBars(fd, first.reqid());
            protobuf::HistoricalDataUpdate update;
            update.set_reqid(first.reqid());
            update.mutable_historicaldatabar()->set_date("third");
            writeMessage(fd, core::kInHistoricalDataUpdate, update);

            const auto cancel = expect<protobuf::CancelHistoricalData>(fd, core::kOutCancelHistoricalData);
            CHECK(cancel.reqid() == first.reqid());
            cancelled = true;

            const auto second = expect<protobuf::HistoricalDataRequest>(fd, core::kOutHistoricalData);
            sendError(fd, second.reqid(), 162);

            expect<protobuf::HistoricalDataRequest>(fd, core::kOutHistoricalData);
            shutdown(fd, SHUT_RDWR);
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        history::BarsRequest request;
        request.endDateTime = "20261224-12:00:00"; // ignored for subscriptions

        const auto live = std::make_shared<Recorder>();
        const auto id = client.history().subscribeBars(request, live);
        CHECK(id);
        CHECK(eventually([&] { return live->bars == 2 && live->updates == 1; }));
        client.history().unsubscribeBars(*id);
        CHECK(eventually([&] { return cancelled.load(); }));

        const auto rejected = std::make_shared<Recorder>();
        CHECK(client.history().subscribeBars(request, rejected));
        CHECK(eventually([&] { return rejected->error == 162; }));

        const auto dropped = std::make_shared<Recorder>();
        CHECK(client.history().subscribeBars(request, dropped));
        CHECK(eventually([&] { return dropped->error == core::kErrNotConnected; }));
        CHECK(live->error == 0);
        CHECK(!client.history().subscribeBars(request, dropped));
    }

    void cancelsOnTimeout() {
        std::atomic cancelled{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            const auto request = expect<protobuf::HistoricalDataRequest>(fd, core::kOutHistoricalData);
            const auto cancel = expect<protobuf::CancelHistoricalData>(fd, core::kOutCancelHistoricalData);
            cancelled = cancel.reqid() == request.reqid();
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        const auto result = client.history().bars({}, 100ms);
        CHECK(!result && result.error().code == core::kErrTimeout);
        CHECK(eventually([&] { return cancelled.load(); }));
    }
}

int main() {
    answersEveryQueryType();
    streamsUntilUnsubscribedRejectedOrDisconnected();
    cancelsOnTimeout();
    std::cout << "all tests passed\n";
}
