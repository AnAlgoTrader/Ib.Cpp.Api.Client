#pragma once

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "DepthMarketDataDescription.pb.h"
#include "SmartComponent.pb.h"

#include "core/Await.h"
#include "core/IMessageSender.h"
#include "core/MessageDispatcher.h"
#include "core/PendingRequests.h"
#include "core/Subscriptions.h"
#include "marketdata/MarketDataObservers.h"
#include "marketdata/MarketDataRequests.h"
#include "marketdata/Quote.h"

namespace marketdata {
    using DepthExchanges = std::vector<protobuf::DepthMarketDataDescription>;
    using SmartComponents = std::vector<protobuf::SmartComponent>;

    // Live market data. Thread-safe. Historical data is in history::HistoryService,
    // live news headlines in news::NewsService.
    //
    //  - x() / requestX() answer once. x() blocks with a timeout; never block or wait
    //    on a future from a callback.
    //  - subscribeX() streams until unsubscribed or disconnected, and returns the
    //    subscription id. Allowed from a callback.
    //
    // TWS limits how many subscriptions can be open at once ("market data lines").
    class MarketDataService : public core::IRequestOwner {
    public:
        static constexpr std::chrono::milliseconds kDefaultTimeout{30000};

        template<typename T>
        using Future = core::PendingRequests<T>::Future;

        MarketDataService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender, core::RequestIds &ids);

        // Applies to later quote requests. Lasts for the connection.
        core::Result<void> setDataType(DataType type) const;

        // ---- quotes ----
        // A one-off quote. It can take up to 11 seconds.
        Future<Quote> requestSnapshot(const protobuf::Contract &contract);

        core::Result<Quote> snapshot(const protobuf::Contract &contract,
                                     std::chrono::milliseconds timeout = kDefaultTimeout);

        // Instruments without a bid and ask, such as indices, never call onQuote().
        // genericTicks: comma separated ids for extra data, e.g. "100,101,233".
        core::Result<int> subscribeQuotes(const protobuf::Contract &contract,
                                          std::shared_ptr<QuoteObserver> observer,
                                          const std::string &genericTicks = {});

        void unsubscribeQuotes(int subscriptionId);

        // ---- depth, ticks and bars ----
        core::Result<int> subscribeDepth(const DepthRequest &request, std::shared_ptr<DepthObserver> observer);

        void unsubscribeDepth(int subscriptionId);

        // ignoreSize: BidAsk only, skip updates that change size but not price.
        core::Result<int> subscribeTickByTick(const protobuf::Contract &contract, TickByTickType type,
                                              std::shared_ptr<TickByTickObserver> observer, bool ignoreSize = false);

        void unsubscribeTickByTick(int subscriptionId);

        // 5-second bars. whatToShow: TRADES, MIDPOINT, BID or ASK.
        core::Result<int> subscribeRealTimeBars(const protobuf::Contract &contract,
                                                std::shared_ptr<RealTimeBarObserver> observer,
                                                const std::string &whatToShow = "TRADES", bool useRth = false);

        void unsubscribeRealTimeBars(int subscriptionId);

        // ---- option calculations, done by TWS ----
        // TWS may send -1 or -2 for a greek it could not compute.
        Future<protobuf::TickOptionComputation> requestImpliedVolatility(const protobuf::Contract &option,
                                                                         double optionPrice, double underlyingPrice);

        core::Result<protobuf::TickOptionComputation> impliedVolatility(
            const protobuf::Contract &option, double optionPrice, double underlyingPrice,
            std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<protobuf::TickOptionComputation> requestOptionPrice(const protobuf::Contract &option,
                                                                   double volatility, double underlyingPrice);

        core::Result<protobuf::TickOptionComputation> optionPrice(
            const protobuf::Contract &option, double volatility, double underlyingPrice,
            std::chrono::milliseconds timeout = kDefaultTimeout);

        // ---- exchanges ----
        // Which exchanges offer market depth.
        Future<DepthExchanges> requestDepthExchanges();

        core::Result<DepthExchanges> depthExchanges(std::chrono::milliseconds timeout = kDefaultTimeout);

        // Exchange letters behind TickReqParams.bboExchange.
        Future<SmartComponents> requestSmartComponents(const std::string &bboExchange);

        core::Result<SmartComponents> smartComponents(const std::string &bboExchange,
                                                      std::chrono::milliseconds timeout = kDefaultTimeout);

        bool onRequestError(const protobuf::ErrorMessage &error) override;

        void onDisconnected() override;

    private:
        struct QuoteSubscription {
            std::shared_ptr<QuoteObserver> observer;
            Quote quote; // touched by the reader thread only
        };

        struct DepthSubscription {
            std::shared_ptr<DepthObserver> observer;
            bool smartDepth = false; // needed again to cancel
        };

        template<typename TTick>
        void onQuoteTick(const TTick &tick, void (QuoteObserver::*onOther)(const TTick &));

        core::Sent<Quote> sendSnapshot(const protobuf::Contract &contract);

        core::Sent<protobuf::TickOptionComputation> sendImpliedVolatility(const protobuf::Contract &option,
                                                                          double optionPrice, double underlyingPrice);

        core::Sent<protobuf::TickOptionComputation> sendOptionPrice(const protobuf::Contract &option,
                                                                    double volatility, double underlyingPrice);

        core::Sent<DepthExchanges> sendDepthExchanges();

        core::Sent<SmartComponents> sendSmartComponents(const std::string &bboExchange);

        // Registers the request, then sends it, so a fast reply cannot be missed.
        template<typename T, typename TMessage>
        core::Sent<T> submit(core::PendingRequests<T> &pending, int msgId, TMessage &message);

        template<typename TObserver, typename TMessage>
        core::Result<int> subscribe(core::Subscriptions<TObserver> &subscriptions,
                                    std::shared_ptr<TObserver> observer, int msgId, TMessage &message);

        template<typename TCancel>
        void cancel(int msgId, int reqId);

        template<typename TCancel, typename T>
        core::Result<T> await(core::PendingRequests<T> &pending, const core::Sent<T> &sent, int cancelMsgId,
                              std::chrono::milliseconds timeout);

        void registerQuoteHandlers(core::MessageDispatcher &dispatcher);

        void registerStreamHandlers(core::MessageDispatcher &dispatcher);

        core::IMessageSender &sender_;
        core::RequestIds &ids_;

        core::PendingRequests<Quote> snapshots_;
        core::PendingRequests<protobuf::TickOptionComputation> impliedVolatilities_;
        core::PendingRequests<protobuf::TickOptionComputation> optionPrices_;
        core::PendingRequests<DepthExchanges> depthExchanges_; // no request id: one shared entry
        core::PendingRequests<SmartComponents> smartComponents_;

        core::Subscriptions<QuoteSubscription> quoteSubscriptions_;
        core::Subscriptions<DepthSubscription> depthSubscriptions_;
        core::Subscriptions<TickByTickObserver> tickByTickObservers_;
        core::Subscriptions<RealTimeBarObserver> barObservers_;
    };
}
