#include "marketdata/MarketDataService.h"

#include <algorithm>
#include <utility>

#include "CalculateImpliedVolatilityRequest.pb.h"
#include "CalculateOptionPriceRequest.pb.h"
#include "CancelCalculateImpliedVolatility.pb.h"
#include "CancelCalculateOptionPrice.pb.h"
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

#include "core/Protocol.h"
#include "core/SafeCall.h"

namespace marketdata {
    namespace {
        constexpr int kExchangesKey = 0;

        const char *name(const TickByTickType type) {
            switch (type) {
                case TickByTickType::Last: return "Last";
                case TickByTickType::AllLast: return "AllLast";
                case TickByTickType::BidAsk: return "BidAsk";
                case TickByTickType::Midpoint: return "MidPoint";
            }
            return "Last";
        }
    }

    MarketDataService::MarketDataService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender,
                                         core::RequestIds &ids)
        : sender_(sender), ids_(ids) {
        registerQuoteHandlers(dispatcher);
        registerStreamHandlers(dispatcher);
    }

    // ---- quotes and option computations -------------------------------------------

    void MarketDataService::registerQuoteHandlers(core::MessageDispatcher &dispatcher) {
        dispatcher.on<protobuf::TickPrice>(core::kInTickPrice, [this](const protobuf::TickPrice &msg) {
            onQuoteTick(msg, &QuoteObserver::onOtherPrice);
        });
        dispatcher.on<protobuf::TickSize>(core::kInTickSize, [this](const protobuf::TickSize &msg) {
            onQuoteTick(msg, &QuoteObserver::onOtherSize);
        });
        dispatcher.on<protobuf::TickSnapshotEnd>(
            core::kInTickSnapshotEnd, [this](const protobuf::TickSnapshotEnd &msg) {
                snapshots_.complete(msg.reqid());
            });
        dispatcher.on<protobuf::TickString>(core::kInTickString, [this](const protobuf::TickString &msg) {
            if (const auto subscription = quoteSubscriptions_.find(msg.reqid())) {
                core::safeCall([&] { subscription->observer->onString(msg); });
            }
        });
        dispatcher.on<protobuf::TickGeneric>(core::kInTickGeneric, [this](const protobuf::TickGeneric &msg) {
            if (const auto subscription = quoteSubscriptions_.find(msg.reqid())) {
                core::safeCall([&] { subscription->observer->onGeneric(msg); });
            }
        });
        dispatcher.on<protobuf::TickReqParams>(core::kInTickReqParams, [this](const protobuf::TickReqParams &msg) {
            if (const auto subscription = quoteSubscriptions_.find(msg.reqid())) {
                core::safeCall([&] { subscription->observer->onParameters(msg); });
            }
        });
        dispatcher.on<protobuf::MarketDataType>(core::kInMarketDataType, [this](const protobuf::MarketDataType &msg) {
            if (const auto subscription = quoteSubscriptions_.find(msg.reqid())) {
                core::safeCall([&] { subscription->observer->onDataType(msg); });
            }
        });
        dispatcher.on<protobuf::RerouteMarketDataRequest>(
            core::kInRerouteMarketData, [this](const protobuf::RerouteMarketDataRequest &msg) {
                if (const auto subscription = quoteSubscriptions_.find(msg.reqid())) {
                    core::safeCall([&] { subscription->observer->onReroute(msg); });
                }
            });
        // Ticks of an option subscription and replies to a calculation share this message.
        dispatcher.on<protobuf::TickOptionComputation>(
            core::kInTickOptionComputation, [this](const protobuf::TickOptionComputation &msg) {
                if (const auto subscription = quoteSubscriptions_.find(msg.reqid())) {
                    core::safeCall([&] { subscription->observer->onOptionComputation(msg); });
                    return;
                }
                const auto assign = [&](protobuf::TickOptionComputation &value) { value = msg; };
                impliedVolatilities_.update(msg.reqid(), assign);
                optionPrices_.update(msg.reqid(), assign);
                impliedVolatilities_.complete(msg.reqid());
                optionPrices_.complete(msg.reqid());
            });
    }

    template<typename TTick>
    void MarketDataService::onQuoteTick(const TTick &tick, void (QuoteObserver::*onOther)(const TTick &)) {
        const auto subscription = quoteSubscriptions_.find(tick.reqid());
        if (!subscription) {
            snapshots_.update(tick.reqid(), [&](Quote &quote) { quote.apply(tick); });
            return;
        }
        Quote &quote = subscription->quote;
        const Quote previous = quote;
        if (!quote.apply(tick)) {
            core::safeCall([&] { (subscription->observer.get()->*onOther)(tick); });
        } else if (quote.bid && quote.ask && quote != previous) {
            core::safeCall([&] { subscription->observer->onQuote(quote); });
        }
    }

    // ---- depth, tick-by-tick, bars and exchanges ----------------------------------

    void MarketDataService::registerStreamHandlers(core::MessageDispatcher &dispatcher) {
        const auto onDepth = [this](const auto &msg) {
            if (const auto subscription = depthSubscriptions_.find(msg.reqid())) {
                core::safeCall([&] { subscription->observer->onDepth(msg.marketdepthdata()); });
            }
        };
        dispatcher.on<protobuf::MarketDepth>(core::kInMarketDepth, onDepth);
        dispatcher.on<protobuf::MarketDepthL2>(core::kInMarketDepthL2, onDepth);
        dispatcher.on<protobuf::RerouteMarketDepthRequest>(
            core::kInRerouteMarketDepth, [this](const protobuf::RerouteMarketDepthRequest &msg) {
                if (const auto subscription = depthSubscriptions_.find(msg.reqid())) {
                    core::safeCall([&] { subscription->observer->onReroute(msg); });
                }
            });

        dispatcher.on<protobuf::TickByTickData>(core::kInTickByTick, [this](const protobuf::TickByTickData &msg) {
            const auto observer = tickByTickObservers_.find(msg.reqid());
            if (!observer) {
                return;
            }
            core::safeCall([&] {
                if (msg.has_historicalticklast()) {
                    observer->onTrade(msg.historicalticklast());
                } else if (msg.has_historicaltickbidask()) {
                    observer->onBidAsk(msg.historicaltickbidask());
                } else if (msg.has_historicaltickmidpoint()) {
                    observer->onMidpoint(msg.historicaltickmidpoint());
                }
            });
        });

        dispatcher.on<protobuf::RealTimeBarTick>(core::kInRealTimeBar, [this](const protobuf::RealTimeBarTick &msg) {
            if (const auto observer = barObservers_.find(msg.reqid())) {
                core::safeCall([&] { observer->onBar(msg); });
            }
        });

        dispatcher.on<protobuf::MarketDepthExchanges>(
            core::kInMarketDepthExchanges, [this](const protobuf::MarketDepthExchanges &msg) {
                depthExchanges_.update(kExchangesKey, [&](DepthExchanges &list) {
                    list.assign(msg.depthmarketdatadescriptions().begin(), msg.depthmarketdatadescriptions().end());
                });
                depthExchanges_.complete(kExchangesKey);
            });
        dispatcher.on<protobuf::SmartComponents>(
            core::kInSmartComponents, [this](const protobuf::SmartComponents &msg) {
                smartComponents_.update(msg.reqid(), [&](SmartComponents &list) {
                    list.assign(msg.smartcomponents().begin(), msg.smartcomponents().end());
                });
                smartComponents_.complete(msg.reqid());
            });
    }

    // ---- sending ------------------------------------------------------------------

    template<typename T, typename TMessage>
    core::Sent<T> MarketDataService::submit(core::PendingRequests<T> &pending, const int msgId, TMessage &message) {
        const int reqId = ids_.next();
        auto [future, added] = pending.add(reqId);
        message.set_reqid(reqId);
        if (!sender_.send(msgId, message)) {
            pending.fail(reqId, core::notSent());
        }
        return {.key = reqId, .future = future};
    }

    template<typename TObserver, typename TMessage>
    core::Result<int> MarketDataService::subscribe(core::Subscriptions<TObserver> &subscriptions,
                                                   std::shared_ptr<TObserver> observer, const int msgId,
                                                   TMessage &message) {
        if (!observer) {
            return std::unexpected(core::RequestError{.code = core::kErrInvalidArgument, .message = "No observer"});
        }
        const int reqId = ids_.next();
        message.set_reqid(reqId);
        subscriptions.add(reqId, std::move(observer));
        if (!sender_.send(msgId, message)) {
            subscriptions.take(reqId);
            return std::unexpected(core::notSent());
        }
        return reqId;
    }

    template<typename TCancel>
    void MarketDataService::cancel(const int msgId, const int reqId) {
        TCancel message;
        message.set_reqid(reqId);
        sender_.send(msgId, message);
    }

    template<typename TCancel, typename T>
    core::Result<T> MarketDataService::await(core::PendingRequests<T> &pending, const core::Sent<T> &sent,
                                             const int cancelMsgId, const std::chrono::milliseconds timeout) {
        if (core::expire(pending, sent, timeout)) {
            cancel<TCancel>(cancelMsgId, sent.key);
        }
        return sent.future.get();
    }

    core::Sent<Quote> MarketDataService::sendSnapshot(const protobuf::Contract &contract) {
        protobuf::MarketDataRequest message;
        *message.mutable_contract() = contract;
        message.set_snapshot(true);
        return submit(snapshots_, core::kOutMarketData, message);
    }

    core::Sent<protobuf::TickOptionComputation> MarketDataService::sendImpliedVolatility(
        const protobuf::Contract &option, const double optionPrice, const double underlyingPrice) {
        protobuf::CalculateImpliedVolatilityRequest message;
        *message.mutable_contract() = option;
        message.set_optionprice(optionPrice);
        message.set_underprice(underlyingPrice);
        return submit(impliedVolatilities_, core::kOutCalcImpliedVolatility, message);
    }

    core::Sent<protobuf::TickOptionComputation> MarketDataService::sendOptionPrice(
        const protobuf::Contract &option, const double volatility, const double underlyingPrice) {
        protobuf::CalculateOptionPriceRequest message;
        *message.mutable_contract() = option;
        message.set_volatility(volatility);
        message.set_underprice(underlyingPrice);
        return submit(optionPrices_, core::kOutCalcOptionPrice, message);
    }

    core::Sent<DepthExchanges> MarketDataService::sendDepthExchanges() {
        auto [future, added] = depthExchanges_.add(kExchangesKey);
        if (added && !sender_.send(core::kOutMarketDepthExchanges, protobuf::MarketDepthExchangesRequest{})) {
            depthExchanges_.fail(kExchangesKey, core::notSent());
        }
        return {.key = kExchangesKey, .future = future};
    }

    core::Sent<SmartComponents> MarketDataService::sendSmartComponents(const std::string &bboExchange) {
        protobuf::SmartComponentsRequest message;
        message.set_bboexchange(bboExchange);
        return submit(smartComponents_, core::kOutSmartComponents, message);
    }

    // ---- public API ---------------------------------------------------------------

    core::Result<void> MarketDataService::setDataType(const DataType type) const {
        protobuf::MarketDataTypeRequest message;
        message.set_marketdatatype(static_cast<int>(type));
        if (!sender_.send(core::kOutMarketDataType, message)) {
            return std::unexpected(core::notSent());
        }
        return {};
    }

    MarketDataService::Future<Quote> MarketDataService::requestSnapshot(const protobuf::Contract &contract) {
        return sendSnapshot(contract).future;
    }

    core::Result<Quote> MarketDataService::snapshot(const protobuf::Contract &contract,
                                                    const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelMarketData>(snapshots_, sendSnapshot(contract), core::kOutCancelMarketData,
                                                 timeout);
    }

    core::Result<int> MarketDataService::subscribeQuotes(const protobuf::Contract &contract,
                                                         std::shared_ptr<QuoteObserver> observer,
                                                         const std::string &genericTicks) {
        protobuf::MarketDataRequest message;
        *message.mutable_contract() = contract;
        if (!genericTicks.empty()) {
            message.set_genericticklist(genericTicks);
        }
        std::shared_ptr<QuoteSubscription> subscription;
        if (observer) {
            subscription = std::make_shared<QuoteSubscription>(std::move(observer));
        }
        return subscribe(quoteSubscriptions_, std::move(subscription), core::kOutMarketData, message);
    }

    void MarketDataService::unsubscribeQuotes(const int subscriptionId) {
        if (quoteSubscriptions_.take(subscriptionId)) {
            cancel<protobuf::CancelMarketData>(core::kOutCancelMarketData, subscriptionId);
        }
    }

    core::Result<int> MarketDataService::subscribeDepth(const DepthRequest &request,
                                                        std::shared_ptr<DepthObserver> observer) {
        protobuf::MarketDepthRequest message;
        *message.mutable_contract() = request.contract;
        message.set_numrows(request.rows);
        message.set_issmartdepth(request.smartDepth);
        std::shared_ptr<DepthSubscription> subscription;
        if (observer) {
            subscription = std::make_shared<DepthSubscription>(std::move(observer), request.smartDepth);
        }
        return subscribe(depthSubscriptions_, std::move(subscription), core::kOutMarketDepth, message);
    }

    void MarketDataService::unsubscribeDepth(const int subscriptionId) {
        if (const auto subscription = depthSubscriptions_.take(subscriptionId)) {
            protobuf::CancelMarketDepth message;
            message.set_reqid(subscriptionId);
            message.set_issmartdepth(subscription->smartDepth);
            sender_.send(core::kOutCancelMarketDepth, message);
        }
    }

    core::Result<int> MarketDataService::subscribeTickByTick(const protobuf::Contract &contract,
                                                             const TickByTickType type,
                                                             std::shared_ptr<TickByTickObserver> observer,
                                                             const bool ignoreSize) {
        protobuf::TickByTickRequest message;
        *message.mutable_contract() = contract;
        message.set_ticktype(name(type));
        message.set_ignoresize(ignoreSize);
        return subscribe(tickByTickObservers_, std::move(observer), core::kOutTickByTick, message);
    }

    void MarketDataService::unsubscribeTickByTick(const int subscriptionId) {
        if (tickByTickObservers_.take(subscriptionId)) {
            cancel<protobuf::CancelTickByTick>(core::kOutCancelTickByTick, subscriptionId);
        }
    }

    core::Result<int> MarketDataService::subscribeRealTimeBars(const protobuf::Contract &contract,
                                                               std::shared_ptr<RealTimeBarObserver> observer,
                                                               const std::string &whatToShow, const bool useRth) {
        protobuf::RealTimeBarsRequest message;
        *message.mutable_contract() = contract;
        message.set_barsize(5); // the only size TWS offers
        message.set_whattoshow(whatToShow);
        message.set_userth(useRth);
        return subscribe(barObservers_, std::move(observer), core::kOutRealTimeBars, message);
    }

    void MarketDataService::unsubscribeRealTimeBars(const int subscriptionId) {
        if (barObservers_.take(subscriptionId)) {
            cancel<protobuf::CancelRealTimeBars>(core::kOutCancelRealTimeBars, subscriptionId);
        }
    }

    MarketDataService::Future<protobuf::TickOptionComputation> MarketDataService::requestImpliedVolatility(
        const protobuf::Contract &option, const double optionPrice, const double underlyingPrice) {
        return sendImpliedVolatility(option, optionPrice, underlyingPrice).future;
    }

    core::Result<protobuf::TickOptionComputation> MarketDataService::impliedVolatility(
        const protobuf::Contract &option, const double optionPrice, const double underlyingPrice,
        const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelCalculateImpliedVolatility>(
            impliedVolatilities_, sendImpliedVolatility(option, optionPrice, underlyingPrice),
            core::kOutCancelCalcImpliedVolatility, timeout);
    }

    MarketDataService::Future<protobuf::TickOptionComputation> MarketDataService::requestOptionPrice(
        const protobuf::Contract &option, const double volatility, const double underlyingPrice) {
        return sendOptionPrice(option, volatility, underlyingPrice).future;
    }

    core::Result<protobuf::TickOptionComputation> MarketDataService::optionPrice(
        const protobuf::Contract &option, const double volatility, const double underlyingPrice,
        const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelCalculateOptionPrice>(
            optionPrices_, sendOptionPrice(option, volatility, underlyingPrice),
            core::kOutCancelCalcOptionPrice, timeout);
    }

    MarketDataService::Future<DepthExchanges> MarketDataService::requestDepthExchanges() {
        return sendDepthExchanges().future;
    }

    core::Result<DepthExchanges> MarketDataService::depthExchanges(const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        const auto sent = sendDepthExchanges();
        core::expire(depthExchanges_, sent, timeout); // TWS has no cancel for this
        return sent.future.get();
    }

    MarketDataService::Future<SmartComponents> MarketDataService::requestSmartComponents(
        const std::string &bboExchange) {
        return sendSmartComponents(bboExchange).future;
    }

    core::Result<SmartComponents> MarketDataService::smartComponents(const std::string &bboExchange,
                                                                     const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        const auto sent = sendSmartComponents(bboExchange);
        core::expire(smartComponents_, sent, timeout); // TWS has no cancel for this
        return sent.future.get();
    }

    // ---- errors and disconnects ---------------------------------------------------

    bool MarketDataService::onRequestError(const protobuf::ErrorMessage &error) {
        const core::RequestError requestError{.code = error.errorcode(), .message = error.errormsg()};
        const auto notify = [&](const auto &observer) {
            if (observer) {
                core::safeCall([&] { observer->onError(requestError); });
            }
            return observer != nullptr;
        };
        const int id = error.id();
        if (const auto quotes = quoteSubscriptions_.take(id)) {
            return notify(quotes->observer);
        }
        if (const auto depth = depthSubscriptions_.take(id)) {
            return notify(depth->observer);
        }
        return notify(tickByTickObservers_.take(id)) ||
               notify(barObservers_.take(id)) ||
               snapshots_.fail(id, requestError) ||
               impliedVolatilities_.fail(id, requestError) ||
               optionPrices_.fail(id, requestError) ||
               smartComponents_.fail(id, requestError);
    }

    void MarketDataService::onDisconnected() {
        const auto error = core::disconnected();
        snapshots_.failAll(error);
        impliedVolatilities_.failAll(error);
        optionPrices_.failAll(error);
        depthExchanges_.failAll(error);
        smartComponents_.failAll(error);

        const auto notify = [&](const auto &observer) {
            core::safeCall([&] { observer->onError(error); });
        };
        std::ranges::for_each(tickByTickObservers_.takeAll(), notify);
        std::ranges::for_each(barObservers_.takeAll(), notify);
        for (const auto &quotes: quoteSubscriptions_.takeAll()) {
            notify(quotes->observer);
        }
        for (const auto &depth: depthSubscriptions_.takeAll()) {
            notify(depth->observer);
        }
    }
}
