#pragma once

#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "Contract.pb.h"
#include "HistoricalNews.pb.h"
#include "NewsArticle.pb.h"
#include "NewsProvider.pb.h"

#include "core/Await.h"
#include "core/IMessageSender.h"
#include "core/MessageDispatcher.h"
#include "core/PendingRequests.h"
#include "news/NewsObservers.h"

namespace news {
    using ProviderList = std::vector<protobuf::NewsProvider>;
    using ProviderCodes = std::vector<std::string>; // e.g. {"BRFG", "DJNL"}

    struct HeadlinesRequest {
        int conId = 0;               // from contracts().details()
        ProviderCodes providerCodes; // from providers()
        std::string startDateTime;   // "yyyy-MM-dd HH:mm:ss"; give start or end, not both
        std::string endDateTime;
        int totalResults = 10;       // 1 to 300
    };

    struct Headlines {
        std::vector<protobuf::HistoricalNews> items;
        bool hasMore = false; // more matched than totalResults
    };

    // News. Thread-safe. News over the API needs its own provider subscriptions.
    //
    // Same two forms as the other services:
    //  - requestX() returns a future at once. Never wait on it from a callback.
    //  - x() blocks with a timeout.
    class NewsService : public core::IRequestOwner {
    public:
        static constexpr std::chrono::milliseconds kDefaultTimeout{30000};

        template<typename T>
        using Future = core::PendingRequests<T>::Future;

        NewsService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender, core::RequestIds &ids);

        // The providers this account can use.
        Future<ProviderList> requestProviders();

        core::Result<ProviderList> providers(std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<Headlines> requestHeadlines(const HeadlinesRequest &request);

        core::Result<Headlines> headlines(const HeadlinesRequest &request,
                                          std::chrono::milliseconds timeout = kDefaultTimeout);

        // Body of a headline. articleType 1 means base64 binary (PDF).
        Future<protobuf::NewsArticle> requestArticle(const std::string &providerCode, const std::string &articleId);

        core::Result<protobuf::NewsArticle> article(const std::string &providerCode, const std::string &articleId,
                                                    std::chrono::milliseconds timeout = kDefaultTimeout);

        // Live headlines for a contract, or for a provider's whole feed with a contract of
        // secType "NEWS" (e.g. symbol "BRFG:BRFG_ALL", exchange "BRFG") and no provider codes.
        // Returns the subscription id. Allowed from a callback. Ends on disconnect.
        core::Result<int> subscribeHeadlines(const protobuf::Contract &contract, const ProviderCodes &providerCodes,
                                             std::shared_ptr<HeadlineObserver> observer);

        // A notification already in progress can still arrive after this returns.
        void unsubscribeHeadlines(int subscriptionId);

        // TWS has one bulletin feed per client, so there is one observer at a time.
        // allMessages also returns the bulletins already issued today.
        core::Result<void> subscribeBulletins(std::shared_ptr<BulletinObserver> observer, bool allMessages = true);

        void unsubscribeBulletins();

        bool onRequestError(const protobuf::ErrorMessage &error) override;

        void onDisconnected() override;

    private:
        core::Sent<ProviderList> sendProviders();

        core::Sent<Headlines> sendHeadlines(const HeadlinesRequest &request);

        core::Sent<protobuf::NewsArticle> sendArticle(const std::string &providerCode, const std::string &articleId);

        template<typename T>
        core::Result<T> await(core::PendingRequests<T> &pending, const core::Sent<T> &sent,
                              std::chrono::milliseconds timeout);

        std::shared_ptr<HeadlineObserver> findHeadlineObserver(int reqId);

        std::shared_ptr<HeadlineObserver> takeHeadlineObserver(int reqId);

        std::shared_ptr<BulletinObserver> bulletinObserver();

        void registerHandlers(core::MessageDispatcher &dispatcher);

        core::IMessageSender &sender_;
        core::RequestIds &ids_;

        core::PendingRequests<ProviderList> providers_; // no request id: one shared entry
        core::PendingRequests<Headlines> headlines_;
        core::PendingRequests<protobuf::NewsArticle> articles_;

        std::mutex subscriptionsMutex_; // never held while calling an observer
        std::unordered_map<int, std::shared_ptr<HeadlineObserver> > headlineObservers_;
        std::shared_ptr<BulletinObserver> bulletinObserver_;
    };
}
