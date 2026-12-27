#pragma once

#include "HistoricalTick.pb.h"
#include "HistoricalTickBidAsk.pb.h"
#include "HistoricalTickLast.pb.h"
#include "MarketDataType.pb.h"
#include "MarketDepthData.pb.h"
#include "RealTimeBarTick.pb.h"
#include "RerouteMarketDataRequest.pb.h"
#include "RerouteMarketDepthRequest.pb.h"
#include "TickGeneric.pb.h"
#include "TickOptionComputation.pb.h"
#include "TickPrice.pb.h"
#include "TickReqParams.pb.h"
#include "TickSize.pb.h"
#include "TickString.pb.h"
#include "core/Request.h"
#include "marketdata/Quote.h"

// Called on the reader thread; keep it short.
// onError() means the subscription is over: TWS rejected it or the connection closed.
namespace marketdata {
    class QuoteObserver {
    public:
        virtual ~QuoteObserver() = default;
        // Called only while both bid and ask are known, whenever the quote changes.
        virtual void onQuote(const Quote &) {}
        // Ticks that are not part of Quote, such as mark price.
        virtual void onOtherPrice(const protobuf::TickPrice &) {}
        virtual void onOtherSize(const protobuf::TickSize &) {}
        virtual void onString(const protobuf::TickString &) {}
        virtual void onGeneric(const protobuf::TickGeneric &) {}
        virtual void onOptionComputation(const protobuf::TickOptionComputation &) {}
        virtual void onParameters(const protobuf::TickReqParams &) {}
        // Whether what follows is live, frozen or delayed.
        virtual void onDataType(const protobuf::MarketDataType &) {}
        // CFDs: subscribe to this underlying instead.
        virtual void onReroute(const protobuf::RerouteMarketDataRequest &) {}
        virtual void onError(const core::RequestError &) {}
    };

    class DepthObserver {
    public:
        virtual ~DepthObserver() = default;
        // operation: 0 insert, 1 update, 2 delete. side: 0 ask, 1 bid.
        // On warning 317 (ConnectionObserver::onWarning) empty the book.
        virtual void onDepth(const protobuf::MarketDepthData &) {}
        virtual void onReroute(const protobuf::RerouteMarketDepthRequest &) {}
        virtual void onError(const core::RequestError &) {}
    };

    class TickByTickObserver {
    public:
        virtual ~TickByTickObserver() = default;
        virtual void onTrade(const protobuf::HistoricalTickLast &) {}
        virtual void onBidAsk(const protobuf::HistoricalTickBidAsk &) {}
        virtual void onMidpoint(const protobuf::HistoricalTick &) {}
        virtual void onError(const core::RequestError &) {}
    };

    class RealTimeBarObserver {
    public:
        virtual ~RealTimeBarObserver() = default;
        virtual void onBar(const protobuf::RealTimeBarTick &) {}
        virtual void onError(const core::RequestError &) {}
    };
}
