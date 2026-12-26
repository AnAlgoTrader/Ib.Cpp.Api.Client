#pragma once

#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "HistogramDataEntry.pb.h"
#include "HistoricalSchedule.pb.h"
#include "HistoricalTick.pb.h"
#include "HistoricalTickBidAsk.pb.h"
#include "HistoricalTickLast.pb.h"

#include "core/Await.h"
#include "core/IMessageSender.h"
#include "core/MessageDispatcher.h"
#include "core/PendingRequests.h"
#include "history/BarObserver.h"
#include "history/HistoryRequests.h"

namespace history {
    using MidpointTicks = std::vector<protobuf::HistoricalTick>;
    using BidAskTicks = std::vector<protobuf::HistoricalTickBidAsk>;
    using TradeTicks = std::vector<protobuf::HistoricalTickLast>;
    using Histogram = std::vector<protobuf::HistogramDataEntry>;

    // Historical market data. Thread-safe.
    //
    // Same two forms as the other services:
    //  - requestX() returns a future at once. Never wait on it from a callback.
    //  - x() blocks with a timeout and cancels the request if it expires.
    //
    // TWS paces historical requests; a violation comes back as error 162.
    class HistoryService : public core::IRequestOwner {
    public:
        static constexpr std::chrono::milliseconds kDefaultTimeout{60000};

        template<typename T>
        using Future = typename core::PendingRequests<T>::Future;

        HistoryService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender, core::RequestIds &ids);

        Future<BarSeries> requestBars(const BarsRequest &request);

        core::Result<BarSeries> bars(const BarsRequest &request,
                                     std::chrono::milliseconds timeout = kDefaultTimeout);

        // Bars up to now, then live updates until unsubscribed. request.endDateTime is ignored,
        // and TWS needs a bar size of at least 5 secs. Returns the subscription id.
        // Allowed from a callback. Subscriptions end on disconnect.
        core::Result<int> subscribeBars(const BarsRequest &request, std::shared_ptr<BarObserver> observer);

        // A notification already in progress can still arrive after this returns.
        void unsubscribeBars(int subscriptionId);

        // Date of the earliest data available.
        Future<std::string> requestHeadTimestamp(const HeadTimestampRequest &request);

        core::Result<std::string> headTimestamp(const HeadTimestampRequest &request,
                                                std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<MidpointTicks> requestMidpointTicks(const TicksRequest &request);

        core::Result<MidpointTicks> midpointTicks(const TicksRequest &request,
                                                  std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<BidAskTicks> requestBidAskTicks(const TicksRequest &request);

        core::Result<BidAskTicks> bidAskTicks(const TicksRequest &request,
                                              std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<TradeTicks> requestTradeTicks(const TicksRequest &request);

        core::Result<TradeTicks> tradeTicks(const TicksRequest &request,
                                            std::chrono::milliseconds timeout = kDefaultTimeout);

        // Traded size per price.
        Future<Histogram> requestHistogram(const HistogramRequest &request);

        core::Result<Histogram> histogram(const HistogramRequest &request,
                                          std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<protobuf::HistoricalSchedule> requestSchedule(const ScheduleRequest &request);

        core::Result<protobuf::HistoricalSchedule> schedule(const ScheduleRequest &request,
                                                            std::chrono::milliseconds timeout = kDefaultTimeout);

        bool onRequestError(const protobuf::ErrorMessage &error) override;

        void onDisconnected() override;

    private:
        struct Subscription {
            std::shared_ptr<BarObserver> observer;
            BarSeries history;      // touched by the reader thread only
            bool delivered = false; // same
        };

        core::Sent<BarSeries> sendBars(const BarsRequest &request);

        core::Sent<std::string> sendHeadTimestamp(const HeadTimestampRequest &request);

        template<typename T>
        core::Sent<T> sendTicks(core::PendingRequests<T> &pending, const TicksRequest &request,
                                const char *whatToShow);

        core::Sent<Histogram> sendHistogram(const HistogramRequest &request);

        core::Sent<protobuf::HistoricalSchedule> sendSchedule(const ScheduleRequest &request);

        // Registers the request, then sends it, so a fast reply cannot be missed.
        template<typename T, typename TMessage>
        core::Sent<T> submit(core::PendingRequests<T> &pending, int msgId, TMessage &message);

        template<typename TCancel, typename T>
        core::Result<T> await(core::PendingRequests<T> &pending, const core::Sent<T> &sent, int cancelMsgId,
                              std::chrono::milliseconds timeout);

        template<typename TCancel>
        void cancel(int msgId, int reqId);

        template<typename T>
        core::Result<T> awaitTicks(core::PendingRequests<T> &pending, const TicksRequest &request,
                                   const char *whatToShow, std::chrono::milliseconds timeout);

        std::shared_ptr<Subscription> findSubscription(int reqId);

        std::shared_ptr<Subscription> takeSubscription(int reqId);

        void registerHandlers(core::MessageDispatcher &dispatcher);

        core::IMessageSender &sender_;
        core::RequestIds &ids_;

        core::PendingRequests<BarSeries> bars_;
        core::PendingRequests<std::string> headTimestamps_;
        core::PendingRequests<MidpointTicks> midpointTicks_;
        core::PendingRequests<BidAskTicks> bidAskTicks_;
        core::PendingRequests<TradeTicks> tradeTicks_;
        core::PendingRequests<Histogram> histograms_;
        core::PendingRequests<protobuf::HistoricalSchedule> schedules_;

        std::mutex subscriptionsMutex_; // never held while calling an observer
        std::unordered_map<int, std::shared_ptr<Subscription> > subscriptions_;
    };
}
