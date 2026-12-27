#include "news/NewsService.h"

#include <ranges>
#include <utility>

#include "CancelMarketData.pb.h"
#include "CancelNewsBulletins.pb.h"
#include "HistoricalNewsEnd.pb.h"
#include "HistoricalNewsRequest.pb.h"
#include "MarketDataRequest.pb.h"
#include "NewsArticleRequest.pb.h"
#include "NewsBulletinsRequest.pb.h"
#include "NewsProviders.pb.h"
#include "NewsProvidersRequest.pb.h"

#include "core/Protocol.h"
#include "core/SafeCall.h"

namespace news {
    namespace {
        constexpr int kProvidersKey = 0;

        std::string join(const ProviderCodes &codes) {
            std::string joined;
            for (const auto &code: codes) {
                if (!joined.empty()) {
                    joined += '+';
                }
                joined += code;
            }
            return joined;
        }

        std::unexpected<core::RequestError> invalid(const char *message) {
            return std::unexpected(core::RequestError{.code = core::kErrInvalidArgument, .message = message});
        }
    }

    NewsService::NewsService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender, core::RequestIds &ids)
        : sender_(sender), ids_(ids) {
        registerHandlers(dispatcher);
    }

    void NewsService::registerHandlers(core::MessageDispatcher &dispatcher) {
        dispatcher.on<protobuf::NewsProviders>(core::kInNewsProviders, [this](const protobuf::NewsProviders &msg) {
            providers_.update(kProvidersKey, [&](ProviderList &list) {
                list.assign(msg.newsproviders().begin(), msg.newsproviders().end());
            });
            providers_.complete(kProvidersKey);
        });

        dispatcher.on<protobuf::HistoricalNews>(core::kInHistoricalNews, [this](const protobuf::HistoricalNews &msg) {
            headlines_.update(msg.reqid(), [&](Headlines &headlines) { headlines.items.push_back(msg); });
        });
        dispatcher.on<protobuf::HistoricalNewsEnd>(
            core::kInHistoricalNewsEnd, [this](const protobuf::HistoricalNewsEnd &msg) {
                headlines_.update(msg.reqid(), [&](Headlines &headlines) { headlines.hasMore = msg.hasmore(); });
                headlines_.complete(msg.reqid());
            });

        dispatcher.on<protobuf::NewsArticle>(core::kInNewsArticle, [this](const protobuf::NewsArticle &msg) {
            articles_.update(msg.reqid(), [&](protobuf::NewsArticle &article) { article = msg; });
            articles_.complete(msg.reqid());
        });

        dispatcher.on<protobuf::TickNews>(core::kInTickNews, [this](const protobuf::TickNews &msg) {
            if (const auto observer = findHeadlineObserver(msg.reqid())) {
                core::safeCall([&] { observer->onHeadline(msg); });
            }
        });

        dispatcher.on<protobuf::NewsBulletin>(core::kInNewsBulletin, [this](const protobuf::NewsBulletin &msg) {
            if (const auto observer = bulletinObserver()) {
                core::safeCall([&] { observer->onBulletin(msg); });
            }
        });
    }

    // ---- sending ----------------------------------------------------------------
    // The entry is registered before sending, so a fast reply cannot be missed.

    core::Sent<ProviderList> NewsService::sendProviders() {
        auto [future, added] = providers_.add(kProvidersKey);
        if (added && !sender_.send(core::kOutNewsProviders, protobuf::NewsProvidersRequest{})) {
            providers_.fail(kProvidersKey, core::notSent());
        }
        return {.key = kProvidersKey, .future = future};
    }

    core::Sent<Headlines> NewsService::sendHeadlines(const HeadlinesRequest &request) {
        const int reqId = ids_.next();
        auto [future, added] = headlines_.add(reqId);

        protobuf::HistoricalNewsRequest message;
        message.set_reqid(reqId);
        message.set_conid(request.conId);
        message.set_providercodes(join(request.providerCodes));
        if (!request.startDateTime.empty()) {
            message.set_startdatetime(request.startDateTime);
        }
        if (!request.endDateTime.empty()) {
            message.set_enddatetime(request.endDateTime);
        }
        message.set_totalresults(request.totalResults);
        if (!sender_.send(core::kOutHistoricalNews, message)) {
            headlines_.fail(reqId, core::notSent());
        }
        return {.key = reqId, .future = future};
    }

    core::Sent<protobuf::NewsArticle> NewsService::sendArticle(const std::string &providerCode,
                                                               const std::string &articleId) {
        const int reqId = ids_.next();
        auto [future, added] = articles_.add(reqId);

        protobuf::NewsArticleRequest message;
        message.set_reqid(reqId);
        message.set_providercode(providerCode);
        message.set_articleid(articleId);
        if (!sender_.send(core::kOutNewsArticle, message)) {
            articles_.fail(reqId, core::notSent());
        }
        return {.key = reqId, .future = future};
    }

    template<typename T>
    core::Result<T> NewsService::await(core::PendingRequests<T> &pending, const core::Sent<T> &sent,
                                       const std::chrono::milliseconds timeout) {
        core::expire(pending, sent, timeout); // TWS has no cancel for these
        return sent.future.get();
    }

    // ---- public API -------------------------------------------------------------

    NewsService::Future<ProviderList> NewsService::requestProviders() {
        return sendProviders().future;
    }

    core::Result<ProviderList> NewsService::providers(const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(providers_, sendProviders(), timeout);
    }

    NewsService::Future<Headlines> NewsService::requestHeadlines(const HeadlinesRequest &request) {
        return sendHeadlines(request).future;
    }

    core::Result<Headlines> NewsService::headlines(const HeadlinesRequest &request,
                                                   const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(headlines_, sendHeadlines(request), timeout);
    }

    NewsService::Future<protobuf::NewsArticle> NewsService::requestArticle(const std::string &providerCode,
                                                                           const std::string &articleId) {
        return sendArticle(providerCode, articleId).future;
    }

    core::Result<protobuf::NewsArticle> NewsService::article(const std::string &providerCode,
                                                             const std::string &articleId,
                                                             const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(articles_, sendArticle(providerCode, articleId), timeout);
    }

    // ---- subscriptions ------------------------------------------------------------

    core::Result<int> NewsService::subscribeHeadlines(const protobuf::Contract &contract,
                                                      const ProviderCodes &providerCodes,
                                                      std::shared_ptr<HeadlineObserver> observer) {
        if (!observer) {
            return invalid("No observer");
        }
        const int reqId = ids_.next();
        protobuf::MarketDataRequest message;
        message.set_reqid(reqId);
        *message.mutable_contract() = contract;
        // "mdoff" suppresses price ticks; 292 is news.
        message.set_genericticklist(providerCodes.empty() ? "mdoff,292" : "mdoff,292:" + join(providerCodes));
        {
            std::lock_guard lock(subscriptionsMutex_);
            headlineObservers_.emplace(reqId, std::move(observer));
        }
        if (!sender_.send(core::kOutMarketData, message)) {
            takeHeadlineObserver(reqId);
            return std::unexpected(core::notSent());
        }
        return reqId;
    }

    void NewsService::unsubscribeHeadlines(const int subscriptionId) {
        if (takeHeadlineObserver(subscriptionId)) {
            protobuf::CancelMarketData message;
            message.set_reqid(subscriptionId);
            sender_.send(core::kOutCancelMarketData, message);
        }
    }

    core::Result<void> NewsService::subscribeBulletins(std::shared_ptr<BulletinObserver> observer,
                                                       const bool allMessages) {
        if (!observer) {
            return invalid("No observer");
        }
        {
            std::lock_guard lock(subscriptionsMutex_);
            if (bulletinObserver_) {
                return invalid("Already subscribed to bulletins");
            }
            bulletinObserver_ = std::move(observer);
        }
        protobuf::NewsBulletinsRequest message;
        message.set_allmessages(allMessages);
        if (!sender_.send(core::kOutNewsBulletins, message)) {
            std::lock_guard lock(subscriptionsMutex_);
            bulletinObserver_.reset();
            return std::unexpected(core::notSent());
        }
        return {};
    }

    void NewsService::unsubscribeBulletins() {
        {
            std::lock_guard lock(subscriptionsMutex_);
            if (!bulletinObserver_) {
                return;
            }
            bulletinObserver_.reset();
        }
        sender_.send(core::kOutCancelNewsBulletins, protobuf::CancelNewsBulletins{});
    }

    std::shared_ptr<HeadlineObserver> NewsService::findHeadlineObserver(const int reqId) {
        std::lock_guard lock(subscriptionsMutex_);
        const auto it = headlineObservers_.find(reqId);
        return it == headlineObservers_.end() ? nullptr : it->second;
    }

    std::shared_ptr<HeadlineObserver> NewsService::takeHeadlineObserver(const int reqId) {
        std::lock_guard lock(subscriptionsMutex_);
        const auto node = headlineObservers_.extract(reqId);
        return node ? node.mapped() : nullptr;
    }

    std::shared_ptr<BulletinObserver> NewsService::bulletinObserver() {
        std::lock_guard lock(subscriptionsMutex_);
        return bulletinObserver_;
    }

    // ---- errors and disconnects ---------------------------------------------------

    bool NewsService::onRequestError(const protobuf::ErrorMessage &error) {
        const core::RequestError requestError{.code = error.errorcode(), .message = error.errormsg()};
        if (const auto observer = takeHeadlineObserver(error.id())) {
            core::safeCall([&] { observer->onError(requestError); });
            return true;
        }
        return headlines_.fail(error.id(), requestError) ||
               articles_.fail(error.id(), requestError);
    }

    void NewsService::onDisconnected() {
        const auto error = core::disconnected();
        providers_.failAll(error);
        headlines_.failAll(error);
        articles_.failAll(error);

        std::unordered_map<int, std::shared_ptr<HeadlineObserver> > closed;
        std::shared_ptr<BulletinObserver> bulletins;
        {
            std::lock_guard lock(subscriptionsMutex_);
            closed.swap(headlineObservers_);
            bulletins.swap(bulletinObserver_);
        }
        for (const auto &observer: closed | std::views::values) {
            core::safeCall([&] { observer->onError(error); });
        }
        if (bulletins) {
            core::safeCall([&] { bulletins->onError(error); });
        }
    }
}
