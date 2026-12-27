#include "account/AccountService.h"

#include <algorithm>
#include <utility>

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

#include "core/Protocol.h"
#include "core/SafeCall.h"

namespace account {
    namespace {
        std::unexpected<core::RequestError> invalid(const char *message) {
            return std::unexpected(core::RequestError{.code = core::kErrInvalidArgument, .message = message});
        }

        // A future that has already failed, for requests that are never sent.
        template<typename T>
        core::Sent<T> rejected(const char *message) {
            std::promise<core::Result<T> > promise;
            promise.set_value(invalid(message));
            return {.key = 0, .future = promise.get_future().share()};
        }

        // Replaces the entry that matches, so a repeated update does not add a duplicate.
        template<typename T, typename Same>
        void upsert(std::vector<T> &items, const T &item, Same same) {
            const auto it = std::ranges::find_if(items, [&](const T &other) { return same(other, item); });
            if (it == items.end()) {
                items.push_back(item);
            } else {
                *it = item;
            }
        }
    }

    AccountService::AccountService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender,
                                   core::RequestIds &ids)
        : sender_(sender), ids_(ids) {
        registerHandlers(dispatcher);
        registerFeedHandlers(dispatcher);
    }

    // ---- replies with a request id -----------------------------------------------

    void AccountService::registerHandlers(core::MessageDispatcher &dispatcher) {
        dispatcher.on<protobuf::AccountSummary>(core::kInAccountSummary, [this](const protobuf::AccountSummary &msg) {
            if (const auto observer = summaryObservers_.find(msg.reqid())) {
                core::safeCall([&] { observer->onValue(msg); });
            } else {
                summaries_.update(msg.reqid(), [&](SummaryValues &values) { values.push_back(msg); });
            }
        });
        dispatcher.on<protobuf::AccountSummaryEnd>(
            core::kInAccountSummaryEnd, [this](const protobuf::AccountSummaryEnd &msg) {
                if (const auto observer = summaryObservers_.find(msg.reqid())) {
                    core::safeCall([&] { observer->onEnd(); });
                } else if (summaries_.complete(msg.reqid())) {
                    cancel<protobuf::CancelAccountSummary>(core::kOutCancelAccountSummary, msg.reqid());
                }
            });

        dispatcher.on<protobuf::PositionMulti>(core::kInPositionMulti, [this](const protobuf::PositionMulti &msg) {
            if (const auto observer = accountPositionObservers_.find(msg.reqid())) {
                core::safeCall([&] { observer->onPosition(msg); });
            } else {
                accountPositions_.update(msg.reqid(), [&](AccountPositions &list) { list.push_back(msg); });
            }
        });
        dispatcher.on<protobuf::PositionMultiEnd>(
            core::kInPositionMultiEnd, [this](const protobuf::PositionMultiEnd &msg) {
                if (const auto observer = accountPositionObservers_.find(msg.reqid())) {
                    core::safeCall([&] { observer->onEnd(); });
                } else if (accountPositions_.complete(msg.reqid())) {
                    cancel<protobuf::CancelPositionsMulti>(core::kOutCancelPositionsMulti, msg.reqid());
                }
            });

        dispatcher.on<protobuf::AccountUpdateMulti>(
            core::kInAccountUpdateMulti, [this](const protobuf::AccountUpdateMulti &msg) {
                if (const auto observer = accountValueObservers_.find(msg.reqid())) {
                    core::safeCall([&] { observer->onValue(msg); });
                } else {
                    accountValues_.update(msg.reqid(), [&](AccountValues &list) { list.push_back(msg); });
                }
            });
        dispatcher.on<protobuf::AccountUpdateMultiEnd>(
            core::kInAccountUpdateMultiEnd, [this](const protobuf::AccountUpdateMultiEnd &msg) {
                if (const auto observer = accountValueObservers_.find(msg.reqid())) {
                    core::safeCall([&] { observer->onEnd(); });
                } else if (accountValues_.complete(msg.reqid())) {
                    cancel<protobuf::CancelAccountUpdatesMulti>(core::kOutCancelAccountUpdatesMulti, msg.reqid());
                }
            });

        dispatcher.on<protobuf::PnL>(core::kInPnL, [this](const protobuf::PnL &msg) {
            if (const auto observer = pnlObservers_.find(msg.reqid())) {
                core::safeCall([&] { observer->onPnL(msg); });
            }
        });
        dispatcher.on<protobuf::PnLSingle>(core::kInPnLSingle, [this](const protobuf::PnLSingle &msg) {
            if (const auto observer = positionPnlObservers_.find(msg.reqid())) {
                core::safeCall([&] { observer->onPnL(msg); });
            }
        });
    }

    // ---- the two feeds without a request id ---------------------------------------

    void AccountService::registerFeedHandlers(core::MessageDispatcher &dispatcher) {
        dispatcher.on<protobuf::AccountValue>(core::kInAccountValue, [this](const protobuf::AccountValue &msg) {
            if (!isFeedAccount(msg.accountname())) {
                return;
            }
            if (const auto observer = portfolioObserver()) {
                core::safeCall([&] { observer->onValue(msg); });
                return;
            }
            portfolios_.update(kFeedKey, [&](Portfolio &portfolio) {
                upsert(portfolio.values, msg, [](const auto &a, const auto &b) {
                    return a.key() == b.key() && a.currency() == b.currency();
                });
            });
        });
        dispatcher.on<protobuf::PortfolioValue>(core::kInPortfolioValue, [this](const protobuf::PortfolioValue &msg) {
            if (!isFeedAccount(msg.accountname())) {
                return;
            }
            if (const auto observer = portfolioObserver()) {
                core::safeCall([&] { observer->onPosition(msg); });
                return;
            }
            portfolios_.update(kFeedKey, [&](Portfolio &portfolio) {
                upsert(portfolio.positions, msg, [](const auto &a, const auto &b) {
                    return a.contract().conid() == b.contract().conid();
                });
            });
        });
        dispatcher.on<protobuf::AccountUpdateTime>(
            core::kInAccountUpdateTime, [this](const protobuf::AccountUpdateTime &msg) {
                if (const auto observer = portfolioObserver()) {
                    core::safeCall([&] { observer->onUpdateTime(msg); });
                    return;
                }
                portfolios_.update(kFeedKey, [&](Portfolio &portfolio) { portfolio.updateTime = msg.timestamp(); });
            });
        dispatcher.on<protobuf::AccountDataEnd>(core::kInAccountDataEnd, [this](const protobuf::AccountDataEnd &msg) {
            if (!isFeedAccount(msg.accountname())) {
                return;
            }
            if (const auto observer = portfolioObserver()) {
                core::safeCall([&] { observer->onEnd(); });
                return;
            }
            std::lock_guard lock(feedMutex_);
            if (portfolios_.complete(kFeedKey)) {
                sendPortfolioRequest(false, feedAccount_);
            }
        });

        dispatcher.on<protobuf::Position>(core::kInPosition, [this](const protobuf::Position &msg) {
            if (const auto observer = positionObserver()) {
                core::safeCall([&] { observer->onPosition(msg); });
                return;
            }
            positions_.update(kFeedKey, [&](Positions &positions) {
                upsert(positions, msg, [](const auto &a, const auto &b) {
                    return a.account() == b.account() && a.contract().conid() == b.contract().conid();
                });
            });
        });
        dispatcher.on<protobuf::PositionEnd>(core::kInPositionEnd, [this](const protobuf::PositionEnd &) {
            if (const auto observer = positionObserver()) {
                core::safeCall([&] { observer->onEnd(); });
                return;
            }
            std::lock_guard lock(feedMutex_);
            if (positions_.complete(kFeedKey)) {
                sendCancelPositions();
            }
        });
    }

    std::shared_ptr<PortfolioObserver> AccountService::portfolioObserver() {
        std::lock_guard lock(feedMutex_);
        return portfolioObserver_;
    }

    std::shared_ptr<PositionObserver> AccountService::positionObserver() {
        std::lock_guard lock(feedMutex_);
        return positionObserver_;
    }

    bool AccountService::isFeedAccount(const std::string &account) {
        std::lock_guard lock(feedMutex_);
        return feedAccount_.empty() || account == feedAccount_;
    }

    // ---- sending ------------------------------------------------------------------
    // Entries are registered before sending, so a fast reply cannot be missed.

    core::Sent<SummaryValues> AccountService::sendSummary(const std::string &tags, const std::string &group) {
        const int reqId = ids_.next();
        auto [future, added] = summaries_.add(reqId);
        protobuf::AccountSummaryRequest message;
        message.set_reqid(reqId);
        message.set_group(group);
        message.set_tags(tags);
        if (!sender_.send(core::kOutAccountSummary, message)) {
            summaries_.fail(reqId, core::notSent());
        }
        return {.key = reqId, .future = future};
    }

    core::Sent<AccountPositions> AccountService::sendAccountPositions(const std::string &account,
                                                                      const std::string &modelCode) {
        const int reqId = ids_.next();
        auto [future, added] = accountPositions_.add(reqId);
        protobuf::PositionsMultiRequest message;
        message.set_reqid(reqId);
        message.set_account(account);
        message.set_modelcode(modelCode);
        if (!sender_.send(core::kOutPositionsMulti, message)) {
            accountPositions_.fail(reqId, core::notSent());
        }
        return {.key = reqId, .future = future};
    }

    core::Sent<AccountValues> AccountService::sendAccountValues(const std::string &account,
                                                                const std::string &modelCode,
                                                                const bool ledgerAndNlv) {
        const int reqId = ids_.next();
        auto [future, added] = accountValues_.add(reqId);
        protobuf::AccountUpdatesMultiRequest message;
        message.set_reqid(reqId);
        message.set_account(account);
        message.set_modelcode(modelCode);
        message.set_ledgerandnlv(ledgerAndNlv);
        if (!sender_.send(core::kOutAccountUpdatesMulti, message)) {
            accountValues_.fail(reqId, core::notSent());
        }
        return {.key = reqId, .future = future};
    }

    bool AccountService::sendPortfolioRequest(const bool subscribe, const std::string &account) const {
        protobuf::AccountDataRequest message;
        message.set_subscribe(subscribe);
        message.set_acctcode(account);
        return sender_.send(core::kOutAccountData, message);
    }

    bool AccountService::sendPositionsRequest() const {
        return sender_.send(core::kOutPositions, protobuf::PositionsRequest{});
    }

    void AccountService::sendCancelPositions() const {
        sender_.send(core::kOutCancelPositions, protobuf::CancelPositions{});
    }

    // Concurrent callers share the request in flight.
    core::Sent<Portfolio> AccountService::sendPortfolio(const std::string &account) {
        std::lock_guard lock(feedMutex_);
        if (portfolioObserver_) {
            return rejected<Portfolio>("Portfolio is subscribed: use its observer");
        }
        auto [future, added] = portfolios_.add(kFeedKey);
        if (!added && account != feedAccount_) {
            return rejected<Portfolio>("A portfolio request for another account is in flight");
        }
        if (added) {
            feedAccount_ = account;
            if (!sendPortfolioRequest(true, account)) {
                portfolios_.fail(kFeedKey, core::notSent());
            }
        }
        return {.key = kFeedKey, .future = future};
    }

    core::Sent<Positions> AccountService::sendPositions() {
        std::lock_guard lock(feedMutex_);
        if (positionObserver_) {
            return rejected<Positions>("Positions are subscribed: use their observer");
        }
        auto [future, added] = positions_.add(kFeedKey);
        if (added && !sendPositionsRequest()) {
            positions_.fail(kFeedKey, core::notSent());
        }
        return {.key = kFeedKey, .future = future};
    }

    template<typename TCancel>
    void AccountService::cancel(const int msgId, const int reqId) {
        TCancel message;
        message.set_reqid(reqId);
        sender_.send(msgId, message);
    }

    template<typename TObserver, typename TMessage>
    core::Result<int> AccountService::subscribe(core::Subscriptions<TObserver> &subscriptions,
                                                std::shared_ptr<TObserver> observer, const int msgId,
                                                TMessage &message) {
        if (!observer) {
            return invalid("No observer");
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

    template<typename TCancel, typename TObserver>
    void AccountService::unsubscribe(core::Subscriptions<TObserver> &subscriptions, const int msgId,
                                     const int reqId) {
        if (subscriptions.take(reqId)) {
            cancel<TCancel>(msgId, reqId);
        }
    }

    template<typename TCancel, typename T>
    core::Result<T> AccountService::await(core::PendingRequests<T> &pending, const core::Sent<T> &sent,
                                          const int cancelMsgId, const std::chrono::milliseconds timeout) {
        if (core::expire(pending, sent, timeout)) {
            cancel<TCancel>(cancelMsgId, sent.key);
        }
        return sent.future.get();
    }

    // ---- summary --------------------------------------------------------------------

    AccountService::Future<SummaryValues> AccountService::requestSummary(const std::string &tags,
                                                                         const std::string &group) {
        return sendSummary(tags, group).future;
    }

    core::Result<SummaryValues> AccountService::summary(const std::string &tags, const std::string &group,
                                                        const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelAccountSummary>(summaries_, sendSummary(tags, group),
                                                     core::kOutCancelAccountSummary, timeout);
    }

    core::Result<int> AccountService::subscribeSummary(std::shared_ptr<SummaryObserver> observer,
                                                       const std::string &tags, const std::string &group) {
        protobuf::AccountSummaryRequest message;
        message.set_group(group);
        message.set_tags(tags);
        return subscribe(summaryObservers_, std::move(observer), core::kOutAccountSummary, message);
    }

    void AccountService::unsubscribeSummary(const int subscriptionId) {
        unsubscribe<protobuf::CancelAccountSummary>(summaryObservers_, core::kOutCancelAccountSummary,
                                                    subscriptionId);
    }

    // ---- portfolio ------------------------------------------------------------------

    AccountService::Future<Portfolio> AccountService::requestPortfolio(const std::string &account) {
        return sendPortfolio(account).future;
    }

    core::Result<Portfolio> AccountService::portfolio(const std::string &account,
                                                      const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        const auto sent = sendPortfolio(account);
        if (core::expire(portfolios_, sent, timeout)) {
            std::lock_guard lock(feedMutex_);
            // Unless someone else has started using the feed in the meantime.
            if (!portfolioObserver_ && !portfolios_.contains(kFeedKey)) {
                sendPortfolioRequest(false, account);
            }
        }
        return sent.future.get();
    }

    core::Result<void> AccountService::subscribePortfolio(std::shared_ptr<PortfolioObserver> observer,
                                                          const std::string &account) {
        if (!observer) {
            return invalid("No observer");
        }
        std::lock_guard lock(feedMutex_);
        if (portfolioObserver_ || portfolios_.contains(kFeedKey)) {
            return invalid("The portfolio feed is in use");
        }
        portfolioObserver_ = std::move(observer);
        feedAccount_ = account;
        if (!sendPortfolioRequest(true, account)) {
            portfolioObserver_.reset();
            return std::unexpected(core::notSent());
        }
        return {};
    }

    void AccountService::unsubscribePortfolio() {
        std::lock_guard lock(feedMutex_);
        if (portfolioObserver_) {
            portfolioObserver_.reset();
            sendPortfolioRequest(false, feedAccount_);
        }
    }

    // ---- positions ------------------------------------------------------------------

    AccountService::Future<Positions> AccountService::requestPositions() {
        return sendPositions().future;
    }

    core::Result<Positions> AccountService::positions(const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        const auto sent = sendPositions();
        if (core::expire(positions_, sent, timeout)) {
            std::lock_guard lock(feedMutex_);
            if (!positionObserver_ && !positions_.contains(kFeedKey)) {
                sendCancelPositions();
            }
        }
        return sent.future.get();
    }

    core::Result<void> AccountService::subscribePositions(std::shared_ptr<PositionObserver> observer) {
        if (!observer) {
            return invalid("No observer");
        }
        std::lock_guard lock(feedMutex_);
        if (positionObserver_ || positions_.contains(kFeedKey)) {
            return invalid("The positions feed is in use");
        }
        positionObserver_ = std::move(observer);
        if (!sendPositionsRequest()) {
            positionObserver_.reset();
            return std::unexpected(core::notSent());
        }
        return {};
    }

    void AccountService::unsubscribePositions() {
        std::lock_guard lock(feedMutex_);
        if (positionObserver_) {
            positionObserver_.reset();
            sendCancelPositions();
        }
    }

    // ---- one account or model -------------------------------------------------------

    AccountService::Future<AccountPositions> AccountService::requestAccountPositions(const std::string &account,
                                                                                     const std::string &modelCode) {
        return sendAccountPositions(account, modelCode).future;
    }

    core::Result<AccountPositions> AccountService::accountPositions(const std::string &account,
                                                                    const std::string &modelCode,
                                                                    const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelPositionsMulti>(accountPositions_, sendAccountPositions(account, modelCode),
                                                     core::kOutCancelPositionsMulti, timeout);
    }

    core::Result<int> AccountService::subscribeAccountPositions(std::shared_ptr<AccountPositionObserver> observer,
                                                                const std::string &account,
                                                                const std::string &modelCode) {
        protobuf::PositionsMultiRequest message;
        message.set_account(account);
        message.set_modelcode(modelCode);
        return subscribe(accountPositionObservers_, std::move(observer), core::kOutPositionsMulti, message);
    }

    void AccountService::unsubscribeAccountPositions(const int subscriptionId) {
        unsubscribe<protobuf::CancelPositionsMulti>(accountPositionObservers_, core::kOutCancelPositionsMulti,
                                                    subscriptionId);
    }

    AccountService::Future<AccountValues> AccountService::requestAccountValues(const std::string &account,
                                                                               const std::string &modelCode,
                                                                               const bool ledgerAndNlv) {
        return sendAccountValues(account, modelCode, ledgerAndNlv).future;
    }

    core::Result<AccountValues> AccountService::accountValues(const std::string &account,
                                                              const std::string &modelCode, const bool ledgerAndNlv,
                                                              const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await<protobuf::CancelAccountUpdatesMulti>(
            accountValues_, sendAccountValues(account, modelCode, ledgerAndNlv),
            core::kOutCancelAccountUpdatesMulti, timeout);
    }

    core::Result<int> AccountService::subscribeAccountValues(std::shared_ptr<AccountValueObserver> observer,
                                                             const std::string &account,
                                                             const std::string &modelCode, const bool ledgerAndNlv) {
        protobuf::AccountUpdatesMultiRequest message;
        message.set_account(account);
        message.set_modelcode(modelCode);
        message.set_ledgerandnlv(ledgerAndNlv);
        return subscribe(accountValueObservers_, std::move(observer), core::kOutAccountUpdatesMulti, message);
    }

    void AccountService::unsubscribeAccountValues(const int subscriptionId) {
        unsubscribe<protobuf::CancelAccountUpdatesMulti>(accountValueObservers_, core::kOutCancelAccountUpdatesMulti,
                                                         subscriptionId);
    }

    // ---- profit and loss ------------------------------------------------------------

    core::Result<int> AccountService::subscribePnL(std::shared_ptr<PnLObserver> observer, const std::string &account,
                                                   const std::string &modelCode) {
        protobuf::PnLRequest message;
        message.set_account(account);
        message.set_modelcode(modelCode);
        return subscribe(pnlObservers_, std::move(observer), core::kOutPnL, message);
    }

    void AccountService::unsubscribePnL(const int subscriptionId) {
        unsubscribe<protobuf::CancelPnL>(pnlObservers_, core::kOutCancelPnL, subscriptionId);
    }

    core::Result<int> AccountService::subscribePositionPnL(std::shared_ptr<PositionPnLObserver> observer,
                                                           const std::string &account, const int conId,
                                                           const std::string &modelCode) {
        protobuf::PnLSingleRequest message;
        message.set_account(account);
        message.set_modelcode(modelCode);
        message.set_conid(conId);
        return subscribe(positionPnlObservers_, std::move(observer), core::kOutPnLSingle, message);
    }

    void AccountService::unsubscribePositionPnL(const int subscriptionId) {
        unsubscribe<protobuf::CancelPnLSingle>(positionPnlObservers_, core::kOutCancelPnLSingle, subscriptionId);
    }

    // ---- errors and disconnects -------------------------------------------------------

    bool AccountService::onRequestError(const protobuf::ErrorMessage &error) {
        const core::RequestError requestError{.code = error.errorcode(), .message = error.errormsg()};
        const auto notify = [&](const auto &observer) {
            if (observer) {
                core::safeCall([&] { observer->onError(requestError); });
            }
            return observer != nullptr;
        };
        const int id = error.id();
        return notify(summaryObservers_.take(id)) ||
               notify(accountPositionObservers_.take(id)) ||
               notify(accountValueObservers_.take(id)) ||
               notify(pnlObservers_.take(id)) ||
               notify(positionPnlObservers_.take(id)) ||
               summaries_.fail(id, requestError) ||
               accountPositions_.fail(id, requestError) ||
               accountValues_.fail(id, requestError);
    }

    void AccountService::onDisconnected() {
        const auto error = core::disconnected();
        summaries_.failAll(error);
        portfolios_.failAll(error);
        positions_.failAll(error);
        accountPositions_.failAll(error);
        accountValues_.failAll(error);

        const auto notify = [&](const auto &observer) {
            if (observer) {
                core::safeCall([&] { observer->onError(error); });
            }
        };
        std::ranges::for_each(summaryObservers_.takeAll(), notify);
        std::ranges::for_each(accountPositionObservers_.takeAll(), notify);
        std::ranges::for_each(accountValueObservers_.takeAll(), notify);
        std::ranges::for_each(pnlObservers_.takeAll(), notify);
        std::ranges::for_each(positionPnlObservers_.takeAll(), notify);

        std::shared_ptr<PortfolioObserver> portfolio;
        std::shared_ptr<PositionObserver> position;
        {
            std::lock_guard lock(feedMutex_);
            portfolio.swap(portfolioObserver_);
            position.swap(positionObserver_);
        }
        notify(portfolio);
        notify(position);
    }
}
