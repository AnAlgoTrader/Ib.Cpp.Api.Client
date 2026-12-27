#include "history/HistoryService.h"

#include <exception>
#include <iostream>
#include <ranges>
#include <utility>

#include "CancelHeadTimestamp.pb.h"
#include "CancelHistogramData.pb.h"
#include "CancelHistoricalData.pb.h"
#include "CancelHistoricalTicks.pb.h"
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

#include "core/Protocol.h"

namespace history {
    namespace {
        protobuf::HistoricalDataRequest toProto(const BarsRequest &request) {
            protobuf::HistoricalDataRequest message;
            *message.mutable_contract() = request.contract;
            if (!request.endDateTime.empty()) {
                message.set_enddatetime(request.endDateTime);
            }
            message.set_duration(request.duration);
            message.set_barsizesetting(request.barSize);
            message.set_whattoshow(request.whatToShow);
            message.set_userth(request.useRth);
            message.set_formatdate(request.formatDate);
            return message;
        }

        // An exception must not escape into the reader thread.
        template<typename Func>
        void callObserver(Func &&func) {
            try {
                func();
            } catch (const std::exception &e) {
                std::cerr << "[ib_client] observer threw: " << e.what() << std::endl;
            } catch (...) {
                std::cerr << "[ib_client] observer threw an unknown exception" << std::endl;
            }
        }
    }

    HistoryService::HistoryService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender,
                                   core::RequestIds &ids)
        : sender_(sender), ids_(ids) {
        registerHandlers(dispatcher);
    }

    void HistoryService::registerHandlers(core::MessageDispatcher &dispatcher) {
        // Bars arrive first, then HistoricalDataEnd, then updates if subscribed.
        dispatcher.on<protobuf::HistoricalData>(core::kInHistoricalData, [this](const protobuf::HistoricalData &msg) {
            const auto append = [&](BarSeries &series) {
                series.bars.insert(series.bars.end(), msg.historicaldatabars().begin(),
                                   msg.historicaldatabars().end());
            };
            if (const auto subscription = findSubscription(msg.reqid())) {
                append(subscription->history);
            } else {
                bars_.update(msg.reqid(), append);
            }
        });
        dispatcher.on<protobuf::HistoricalDataEnd>(
            core::kInHistoricalDataEnd, [this](const protobuf::HistoricalDataEnd &msg) {
                const auto finish = [&](BarSeries &series) {
                    series.startDateTime = msg.startdatestr();
                    series.endDateTime = msg.enddatestr();
                };
                if (const auto subscription = findSubscription(msg.reqid())) {
                    if (!std::exchange(subscription->delivered, true)) {
                        finish(subscription->history);
                        callObserver([&] { subscription->observer->onHistory(subscription->history); });
                        subscription->history = {};
                    }
                } else {
                    bars_.update(msg.reqid(), finish);
                    bars_.complete(msg.reqid());
                }
            });
        dispatcher.on<protobuf::HistoricalDataUpdate>(
            core::kInHistoricalDataUpdate, [this](const protobuf::HistoricalDataUpdate &msg) {
                if (const auto subscription = findSubscription(msg.reqid()); subscription && msg.has_historicaldatabar()) {
                    callObserver([&] { subscription->observer->onBarUpdate(msg.historicaldatabar()); });
                }
            });

        dispatcher.on<protobuf::HeadTimestamp>(core::kInHeadTimestamp, [this](const protobuf::HeadTimestamp &msg) {
            headTimestamps_.update(msg.reqid(), [&](std::string &value) { value = msg.headtimestamp(); });
            headTimestamps_.complete(msg.reqid());
        });

        // Ticks may come in several messages; isDone marks the last one.
        dispatcher.on<protobuf::HistoricalTicks>(
            core::kInHistoricalTicks, [this](const protobuf::HistoricalTicks &msg) {
                midpointTicks_.update(msg.reqid(), [&](MidpointTicks &ticks) {
                    ticks.insert(ticks.end(), msg.historicalticks().begin(), msg.historicalticks().end());
                });
                if (msg.isdone()) {
                    midpointTicks_.complete(msg.reqid());
                }
            });
        dispatcher.on<protobuf::HistoricalTicksBidAsk>(
            core::kInHistoricalTicksBidAsk, [this](const protobuf::HistoricalTicksBidAsk &msg) {
                bidAskTicks_.update(msg.reqid(), [&](BidAskTicks &ticks) {
                    ticks.insert(ticks.end(), msg.historicalticksbidask().begin(), msg.historicalticksbidask().end());
                });
                if (msg.isdone()) {
                    bidAskTicks_.complete(msg.reqid());
                }
            });
        dispatcher.on<protobuf::HistoricalTicksLast>(
            core::kInHistoricalTicksLast, [this](const protobuf::HistoricalTicksLast &msg) {
                tradeTicks_.update(msg.reqid(), [&](TradeTicks &ticks) {
                    ticks.insert(ticks.end(), msg.historicaltickslast().begin(), msg.historicaltickslast().end());
                });
                if (msg.isdone()) {
                    tradeTicks_.complete(msg.reqid());
                }
            });

        dispatcher.on<protobuf::HistogramData>(core::kInHistogramData, [this](const protobuf::HistogramData &msg) {
            histograms_.update(msg.reqid(), [&](Histogram &histogram) {
                histogram.assign(msg.histogramdataentries().begin(), msg.histogramdataentries().end());
            });
            histograms_.complete(msg.reqid());
        });

        dispatcher.on<protobuf::HistoricalSchedule>(
            core::kInHistoricalSchedule, [this](const protobuf::HistoricalSchedule &msg) {
                schedules_.update(msg.reqid(), [&](protobuf::HistoricalSchedule &value) { value = msg; });
                schedules_.complete(msg.reqid());
            });
    }

    // ---- sending ----------------------------------------------------------------

    template<typename T, typename TMessage>
    core::Sent<T> HistoryService::submit(core::PendingRequests<T> &pending, const int msgId, TMessage &message) {
        const int reqId = ids_.next();
        auto [future, added] = pending.add(reqId);
        message.set_reqid(reqId);
        if (!sender_.send(msgId, message)) {
            pending.fail(reqId, core::notSent());
        }
        return {.key = reqId, .future = future};
    }

    core::Sent<BarSeries> HistoryService::sendBars(const BarsRequest &request) {
        auto message = toProto(request);
        return submit(bars_, core::kOutHistoricalData, message);
    }

    core::Sent<std::string> HistoryService::sendHeadTimestamp(const HeadTimestampRequest &request) {
        protobuf::HeadTimestampRequest message;
        *message.mutable_contract() = request.contract;
        message.set_whattoshow(request.whatToShow);
        message.set_userth(request.useRth);
        message.set_formatdate(request.formatDate);
        return submit(headTimestamps_, core::kOutHeadTimestamp, message);
    }

    template<typename T>
    core::Sent<T> HistoryService::sendTicks(core::PendingRequests<T> &pending, const TicksRequest &request,
                                            const char *whatToShow) {
        protobuf::HistoricalTicksRequest message;
        *message.mutable_contract() = request.contract;
        if (!request.startDateTime.empty()) {
            message.set_startdatetime(request.startDateTime);
        }
        if (!request.endDateTime.empty()) {
            message.set_enddatetime(request.endDateTime);
        }
        message.set_numberofticks(request.numberOfTicks);
        message.set_whattoshow(whatToShow);
        message.set_userth(request.useRth);
        message.set_ignoresize(request.ignoreSize);
        return submit(pending, core::kOutHistoricalTicks, message);
    }

    core::Sent<Histogram> HistoryService::sendHistogram(const HistogramRequest &request) {
        protobuf::HistogramDataRequest message;
        *message.mutable_contract() = request.contract;
        message.set_timeperiod(request.timePeriod);
        message.set_userth(request.useRth);
        return submit(histograms_, core::kOutHistogramData, message);
    }

    core::Sent<protobuf::HistoricalSchedule> HistoryService::sendSchedule(const ScheduleRequest &request) {
        auto message = toProto({
            .contract = request.contract, .endDateTime = request.endDateTime, .duration = request.duration,
            .barSize = "1 day", .whatToShow = "SCHEDULE", .useRth = request.useRth
        });
        return submit(schedules_, core::kOutHistoricalData, message);
    }

    template<typename TCancel>
    void HistoryService::cancel(const int msgId, const int reqId) {
        TCancel message;
        message.set_reqid(reqId);
        sender_.send(msgId, message);
    }

    template<typename TCancel, typename T>
    core::Result<T> HistoryService::await(core::PendingRequests<T> &pending, const core::Sent<T> &sent,
                                          const int cancelMsgId, const std::chrono::milliseconds timeout) {
        if (core::expire(pending, sent, timeout)) {
            cancel<TCancel>(cancelMsgId, sent.key);
        }
        return sent.future.get();
    }

    template<typename T>
    core::Result<T> HistoryService::awaitTicks(core::PendingRequests<T> &pending, const TicksRequest &request,
                                               const char *whatToShow, const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        const auto sent = sendTicks(pending, request, whatToShow);
        // Cancelling ticks is newer than the minimum server version.
        if (core::expire(pending, sent, timeout) && sender_.serverVersion() >= core::kMinCancelHistoricalTicksServerVer) {
            cancel<protobuf::CancelHistoricalTicks>(core::kOutCancelHistoricalTicks, sent.key);
        }
        return sent.future.get();
    }

    // ---- public API -------------------------------------------------------------

    HistoryService::Future<BarSeries> HistoryService::requestBars(const BarsRequest &request) {
        return sendBars(request).future;
    }

    core::Result<BarSeries> HistoryService::bars(const BarsRequest &request, const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelHistoricalData>(bars_, sendBars(request), core::kOutCancelHistoricalData,
                                                     timeout);
    }

    core::Result<int> HistoryService::subscribeBars(const BarsRequest &request,
                                                    std::shared_ptr<BarObserver> observer) {
        if (!observer) {
            return std::unexpected(core::RequestError{.code = core::kErrInvalidArgument, .message = "No observer"});
        }
        auto message = toProto(request);
        message.clear_enddatetime(); // TWS rejects an end date on a live request
        message.set_keepuptodate(true);
        const int reqId = ids_.next();
        message.set_reqid(reqId);

        auto subscription = std::make_shared<Subscription>();
        subscription->observer = std::move(observer);
        {
            std::lock_guard lock(subscriptionsMutex_);
            subscriptions_.emplace(reqId, std::move(subscription));
        }
        if (!sender_.send(core::kOutHistoricalData, message)) {
            takeSubscription(reqId);
            return std::unexpected(core::notSent());
        }
        return reqId;
    }

    void HistoryService::unsubscribeBars(const int subscriptionId) {
        if (takeSubscription(subscriptionId)) {
            cancel<protobuf::CancelHistoricalData>(core::kOutCancelHistoricalData, subscriptionId);
        }
    }

    HistoryService::Future<std::string> HistoryService::requestHeadTimestamp(const HeadTimestampRequest &request) {
        return sendHeadTimestamp(request).future;
    }

    core::Result<std::string> HistoryService::headTimestamp(const HeadTimestampRequest &request,
                                                            const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelHeadTimestamp>(headTimestamps_, sendHeadTimestamp(request),
                                                    core::kOutCancelHeadTimestamp, timeout);
    }

    HistoryService::Future<MidpointTicks> HistoryService::requestMidpointTicks(const TicksRequest &request) {
        return sendTicks(midpointTicks_, request, "MIDPOINT").future;
    }

    core::Result<MidpointTicks> HistoryService::midpointTicks(const TicksRequest &request,
                                                              const std::chrono::milliseconds timeout) {
        return awaitTicks(midpointTicks_, request, "MIDPOINT", timeout);
    }

    HistoryService::Future<BidAskTicks> HistoryService::requestBidAskTicks(const TicksRequest &request) {
        return sendTicks(bidAskTicks_, request, "BID_ASK").future;
    }

    core::Result<BidAskTicks> HistoryService::bidAskTicks(const TicksRequest &request,
                                                          const std::chrono::milliseconds timeout) {
        return awaitTicks(bidAskTicks_, request, "BID_ASK", timeout);
    }

    HistoryService::Future<TradeTicks> HistoryService::requestTradeTicks(const TicksRequest &request) {
        return sendTicks(tradeTicks_, request, "TRADES").future;
    }

    core::Result<TradeTicks> HistoryService::tradeTicks(const TicksRequest &request,
                                                        const std::chrono::milliseconds timeout) {
        return awaitTicks(tradeTicks_, request, "TRADES", timeout);
    }

    HistoryService::Future<Histogram> HistoryService::requestHistogram(const HistogramRequest &request) {
        return sendHistogram(request).future;
    }

    core::Result<Histogram> HistoryService::histogram(const HistogramRequest &request,
                                                      const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelHistogramData>(histograms_, sendHistogram(request),
                                                    core::kOutCancelHistogramData, timeout);
    }

    HistoryService::Future<protobuf::HistoricalSchedule> HistoryService::requestSchedule(
        const ScheduleRequest &request) {
        return sendSchedule(request).future;
    }

    core::Result<protobuf::HistoricalSchedule> HistoryService::schedule(const ScheduleRequest &request,
                                                                        const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelHistoricalData>(schedules_, sendSchedule(request),
                                                     core::kOutCancelHistoricalData, timeout);
    }

    // ---- subscriptions ------------------------------------------------------------

    std::shared_ptr<HistoryService::Subscription> HistoryService::findSubscription(const int reqId) {
        std::lock_guard lock(subscriptionsMutex_);
        const auto it = subscriptions_.find(reqId);
        return it == subscriptions_.end() ? nullptr : it->second;
    }

    std::shared_ptr<HistoryService::Subscription> HistoryService::takeSubscription(const int reqId) {
        std::lock_guard lock(subscriptionsMutex_);
        const auto node = subscriptions_.extract(reqId);
        return node ? node.mapped() : nullptr;
    }

    // ---- errors and disconnects ---------------------------------------------------

    bool HistoryService::onRequestError(const protobuf::ErrorMessage &error) {
        const core::RequestError requestError{.code = error.errorcode(), .message = error.errormsg()};
        if (const auto subscription = takeSubscription(error.id())) {
            callObserver([&] { subscription->observer->onError(requestError); });
            return true;
        }
        return bars_.fail(error.id(), requestError) ||
               headTimestamps_.fail(error.id(), requestError) ||
               midpointTicks_.fail(error.id(), requestError) ||
               bidAskTicks_.fail(error.id(), requestError) ||
               tradeTicks_.fail(error.id(), requestError) ||
               histograms_.fail(error.id(), requestError) ||
               schedules_.fail(error.id(), requestError);
    }

    void HistoryService::onDisconnected() {
        const auto error = core::disconnected();
        bars_.failAll(error);
        headTimestamps_.failAll(error);
        midpointTicks_.failAll(error);
        bidAskTicks_.failAll(error);
        tradeTicks_.failAll(error);
        histograms_.failAll(error);
        schedules_.failAll(error);

        std::unordered_map<int, std::shared_ptr<Subscription> > closed;
        {
            std::lock_guard lock(subscriptionsMutex_);
            closed.swap(subscriptions_);
        }
        for (const auto &subscription: closed | std::views::values) {
            callObserver([&] { subscription->observer->onError(error); });
        }
    }
}
