// Market data requests and subscriptions against the fake TWS.
#include <atomic>

#include "FakeTws.h"

#include "CalculateImpliedVolatilityRequest.pb.h"
#include "CalculateOptionPriceRequest.pb.h"
#include "CancelMarketData.pb.h"
#include "CancelMarketDepth.pb.h"
#include "CancelRealTimeBars.pb.h"
#include "CancelTickByTick.pb.h"
#include "MarketDataRequest.pb.h"
#include "MarketDataTypeRequest.pb.h"
#include "MarketDepth.pb.h"
#include "MarketDepthExchanges.pb.h"
#include "MarketDepthExchangesRequest.pb.h"
#include "MarketDepthL2.pb.h"
#include "MarketDepthRequest.pb.h"
#include "RealTimeBarsRequest.pb.h"
#include "SmartComponents.pb.h"
#include "SmartComponentsRequest.pb.h"
#include "TickByTickData.pb.h"
#include "TickByTickRequest.pb.h"
#include "TickSnapshotEnd.pb.h"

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

    void sendError(const int fd, const int reqId, const int code) {
        protobuf::ErrorMessage error;
        error.set_id(reqId);
        error.set_errorcode(code);
        error.set_errormsg("test");
        writeMessage(fd, core::kInErrorMsg, error);
    }

    void sendPrice(const int fd, const int reqId, const int type, const double price, const std::string &size) {
        protobuf::TickPrice tick;
        tick.set_reqid(reqId);
        tick.set_ticktype(type);
        tick.set_price(price);
        tick.set_size(size);
        writeMessage(fd, core::kInTickPrice, tick);
    }

    void answersOneOffQueries() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd);
            CHECK(expect<protobuf::MarketDataTypeRequest>(fd, core::kOutMarketDataType).marketdatatype() == 3);

            const auto snapshot = expect<protobuf::MarketDataRequest>(fd, core::kOutMarketData);
            CHECK(snapshot.snapshot());
            sendError(fd, snapshot.reqid(), 10167); // warning: the request goes on
            sendPrice(fd, snapshot.reqid(), 66, 10.0, "5"); // delayed bid
            sendPrice(fd, snapshot.reqid(), 67, -1.0, "0"); // no ask
            sendPrice(fd, snapshot.reqid(), 75, 9.0, "");   // delayed close
            protobuf::TickSize volume;
            volume.set_reqid(snapshot.reqid());
            volume.set_ticktype(74);
            volume.set_size("1000");
            writeMessage(fd, core::kInTickSize, volume);
            reply<protobuf::TickSnapshotEnd>(fd, core::kInTickSnapshotEnd, snapshot.reqid());

            const auto volatility = expect<protobuf::CalculateImpliedVolatilityRequest>(
                fd, core::kOutCalcImpliedVolatility);
            protobuf::TickOptionComputation computation;
            computation.set_reqid(volatility.reqid());
            computation.set_impliedvol(0.25);
            writeMessage(fd, core::kInTickOptionComputation, computation);

            const auto price = expect<protobuf::CalculateOptionPriceRequest>(fd, core::kOutCalcOptionPrice);
            computation.set_reqid(price.reqid());
            computation.set_optprice(2.5);
            writeMessage(fd, core::kInTickOptionComputation, computation);

            expect<protobuf::MarketDepthExchangesRequest>(fd, core::kOutMarketDepthExchanges);
            protobuf::MarketDepthExchanges exchanges;
            exchanges.add_depthmarketdatadescriptions()->set_exchange("ISLAND");
            writeMessage(fd, core::kInMarketDepthExchanges, exchanges);

            const auto components = expect<protobuf::SmartComponentsRequest>(fd, core::kOutSmartComponents);
            protobuf::SmartComponents smart;
            smart.set_reqid(components.reqid());
            smart.add_smartcomponents()->set_exchange("NYSE");
            writeMessage(fd, core::kInSmartComponents, smart);
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        auto &data = client.marketData();

        CHECK(data.setDataType(marketdata::DataType::Delayed));
        const auto quote = data.snapshot({});
        CHECK(quote && quote->delayed && quote->bid == 10.0 && quote->bidSize == "5");
        CHECK(!quote->ask && quote->close == 9.0 && quote->volume == "1000");
        const auto volatility = data.impliedVolatility({}, 2.5, 100);
        CHECK(volatility && volatility->impliedvol() == 0.25);
        const auto price = data.optionPrice({}, 0.25, 100);
        CHECK(price && price->optprice() == 2.5);
        const auto exchanges = data.depthExchanges();
        CHECK(exchanges && exchanges->size() == 1);
        const auto components = data.smartComponents("a6");
        CHECK(components && components->size() == 1);
    }

    struct Quotes : marketdata::QuoteObserver {
        std::atomic<int> quotes{0}, incomplete{0}, others{0}, error{0};
        void onQuote(const marketdata::Quote &q) override {
            if (!q.bid || !q.ask) ++incomplete;
            ++quotes;
        }
        void onOtherPrice(const protobuf::TickPrice &) override { ++others; }
        void onError(const core::RequestError &e) override { error = e.code; }
    };

    struct Depth : marketdata::DepthObserver {
        std::atomic<int> updates{0}, error{0};
        void onDepth(const protobuf::MarketDepthData &) override { ++updates; }
        void onError(const core::RequestError &e) override { error = e.code; }
    };

    struct Ticks : marketdata::TickByTickObserver {
        std::atomic<int> trades{0}, bidAsks{0}, midpoints{0};
        void onTrade(const protobuf::HistoricalTickLast &) override { ++trades; }
        void onBidAsk(const protobuf::HistoricalTickBidAsk &) override { ++bidAsks; }
        void onMidpoint(const protobuf::HistoricalTick &) override { ++midpoints; }
    };

    struct Bars : marketdata::RealTimeBarObserver {
        std::atomic<int> count{0}, error{0};
        void onBar(const protobuf::RealTimeBarTick &) override { ++count; }
        void onError(const core::RequestError &e) override { error = e.code; }
    };

    void streamsUntilUnsubscribedRejectedOrDisconnected() {
        std::atomic cancelled{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd);
            const auto quotes = expect<protobuf::MarketDataRequest>(fd, core::kOutMarketData);
            CHECK(!quotes.snapshot() && quotes.genericticklist() == "233");
            sendPrice(fd, quotes.reqid(), 4, 10.0, "1");  // last only: nothing yet
            sendPrice(fd, quotes.reqid(), 1, 9.0, "1");   // bid only: nothing yet
            sendPrice(fd, quotes.reqid(), 2, 11.0, "1");  // complete: first quote
            sendPrice(fd, quotes.reqid(), 2, 11.0, "1");  // unchanged: no event
            sendPrice(fd, quotes.reqid(), 1, -1.0, "0");  // bid gone: silent
            sendPrice(fd, quotes.reqid(), 1, 9.5, "1");   // back: second quote
            sendPrice(fd, quotes.reqid(), 37, 10.0, "");  // mark price
            expect<protobuf::CancelMarketData>(fd, core::kOutCancelMarketData);

            const auto depth = expect<protobuf::MarketDepthRequest>(fd, core::kOutMarketDepth);
            CHECK(depth.issmartdepth() && depth.numrows() == 5);
            reply<protobuf::MarketDepth>(fd, core::kInMarketDepth, depth.reqid());
            sendError(fd, depth.reqid(), 317); // book reset: the subscription goes on
            reply<protobuf::MarketDepthL2>(fd, core::kInMarketDepthL2, depth.reqid());
            CHECK(expect<protobuf::CancelMarketDepth>(fd, core::kOutCancelMarketDepth).issmartdepth());

            const auto ticks = expect<protobuf::TickByTickRequest>(fd, core::kOutTickByTick);
            CHECK(ticks.ticktype() == "BidAsk");
            protobuf::TickByTickData tick;
            tick.set_reqid(ticks.reqid());
            tick.mutable_historicalticklast();
            writeMessage(fd, core::kInTickByTick, tick);
            tick.mutable_historicaltickbidask();
            writeMessage(fd, core::kInTickByTick, tick);
            tick.mutable_historicaltickmidpoint();
            writeMessage(fd, core::kInTickByTick, tick);
            expect<protobuf::CancelTickByTick>(fd, core::kOutCancelTickByTick);

            const auto bars = expect<protobuf::RealTimeBarsRequest>(fd, core::kOutRealTimeBars);
            CHECK(bars.barsize() == 5 && bars.whattoshow() == "TRADES");
            reply<protobuf::RealTimeBarTick>(fd, core::kInRealTimeBar, bars.reqid());
            expect<protobuf::CancelRealTimeBars>(fd, core::kOutCancelRealTimeBars);
            cancelled = true;

            sendError(fd, expect<protobuf::MarketDataRequest>(fd, core::kOutMarketData).reqid(), 354);

            expect<protobuf::MarketDepthRequest>(fd, core::kOutMarketDepth);
            expect<protobuf::RealTimeBarsRequest>(fd, core::kOutRealTimeBars);
            shutdown(fd, SHUT_RDWR);
        });
        IbClient client;
        CHECK(client.connect(server.options()));
        auto &data = client.marketData();

        const auto quotes = std::make_shared<Quotes>();
        const auto quoteId = data.subscribeQuotes({}, quotes, "233");
        CHECK(quoteId);
        CHECK(eventually([&] { return quotes->others == 1; }));
        CHECK(quotes->quotes == 2 && quotes->incomplete == 0);
        data.unsubscribeQuotes(*quoteId);

        const auto depth = std::make_shared<Depth>();
        const auto depthId = data.subscribeDepth({.smartDepth = true}, depth);
        CHECK(depthId);
        CHECK(eventually([&] { return depth->updates == 2; }));
        data.unsubscribeDepth(*depthId);

        const auto ticks = std::make_shared<Ticks>();
        const auto tickId = data.subscribeTickByTick({}, marketdata::TickByTickType::BidAsk, ticks);
        CHECK(tickId);
        CHECK(eventually([&] { return ticks->trades == 1 && ticks->bidAsks == 1 && ticks->midpoints == 1; }));
        data.unsubscribeTickByTick(*tickId);

        const auto bars = std::make_shared<Bars>();
        const auto barId = data.subscribeRealTimeBars({}, bars);
        CHECK(barId);
        CHECK(eventually([&] { return bars->count == 1; }));
        data.unsubscribeRealTimeBars(*barId);
        CHECK(eventually([&] { return cancelled.load(); }));

        const auto rejected = std::make_shared<Quotes>();
        CHECK(data.subscribeQuotes({}, rejected));
        CHECK(eventually([&] { return rejected->error == 354; }));

        const auto droppedDepth = std::make_shared<Depth>();
        const auto droppedBars = std::make_shared<Bars>();
        CHECK(data.subscribeDepth({}, droppedDepth));
        CHECK(data.subscribeRealTimeBars({}, droppedBars));
        CHECK(eventually([&] {
            return droppedDepth->error == core::kErrNotConnected && droppedBars->error == core::kErrNotConnected;
        }));
        CHECK(quotes->error == 0 && depth->error == 0);
        CHECK(!data.subscribeQuotes({}, quotes));
        CHECK(!data.subscribeDepth({}, nullptr));
    }
}

int main() {
    answersOneOffQueries();
    streamsUntilUnsubscribedRejectedOrDisconnected();
    std::cout << "all tests passed\n";
}
