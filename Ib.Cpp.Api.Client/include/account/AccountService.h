#pragma once

#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "account/AccountObservers.h"
#include "core/Await.h"
#include "core/IMessageSender.h"
#include "core/MessageDispatcher.h"
#include "core/PendingRequests.h"
#include "core/Subscriptions.h"

namespace account {
    using SummaryValues = std::vector<protobuf::AccountSummary>;
    using Positions = std::vector<protobuf::Position>;
    using AccountPositions = std::vector<protobuf::PositionMulti>;
    using AccountValues = std::vector<protobuf::AccountUpdateMulti>;

    struct Portfolio {
        std::vector<protobuf::AccountValue> values;
        std::vector<protobuf::PortfolioValue> positions;
        std::string updateTime;
    };

    inline constexpr auto kDefaultSummaryTags =
            "AccountType,NetLiquidation,TotalCashValue,SettledCash,BuyingPower,GrossPositionValue,"
            "InitMarginReq,MaintMarginReq,AvailableFunds,ExcessLiquidity";

    // Account and portfolio data. Thread-safe. Account ids arrive in
    // ConnectionObserver::onManagedAccounts; an empty one works on single-account logins.
    //
    //  - x() / requestX() return the current data once and then stop the TWS feed.
    //  - subscribeX() keeps it coming until unsubscribed or disconnected.
    //  - x() blocks with a timeout. Never block or wait on a future from a callback.
    //
    // TWS has a single feed for positions() and one for portfolio(), so each of those can
    // be subscribed once, and has no one-off query while it is subscribed.
    class AccountService : public core::IRequestOwner {
    public:
        static constexpr std::chrono::milliseconds kDefaultTimeout{30000};

        template<typename T>
        using Future = core::PendingRequests<T>::Future;

        AccountService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender, core::RequestIds &ids);

        // ---- summary. TWS allows two summary requests at a time. ----
        Future<SummaryValues> requestSummary(const std::string &tags = kDefaultSummaryTags,
                                             const std::string &group = "All");

        core::Result<SummaryValues> summary(const std::string &tags = kDefaultSummaryTags,
                                            const std::string &group = "All",
                                            std::chrono::milliseconds timeout = kDefaultTimeout);

        // Changes arrive about every three minutes. Returns the subscription id.
        core::Result<int> subscribeSummary(std::shared_ptr<SummaryObserver> observer,
                                           const std::string &tags = kDefaultSummaryTags,
                                           const std::string &group = "All");

        void unsubscribeSummary(int subscriptionId);

        // ---- portfolio: account values and positions with market value ----
        Future<Portfolio> requestPortfolio(const std::string &account = {});

        core::Result<Portfolio> portfolio(const std::string &account = {},
                                          std::chrono::milliseconds timeout = kDefaultTimeout);

        core::Result<void> subscribePortfolio(std::shared_ptr<PortfolioObserver> observer,
                                              const std::string &account = {});

        void unsubscribePortfolio();

        // ---- positions of all accounts ----
        Future<Positions> requestPositions();

        core::Result<Positions> positions(std::chrono::milliseconds timeout = kDefaultTimeout);

        core::Result<void> subscribePositions(std::shared_ptr<PositionObserver> observer);

        void unsubscribePositions();

        // ---- positions and values of one account or model ----
        Future<AccountPositions> requestAccountPositions(const std::string &account,
                                                         const std::string &modelCode = {});

        core::Result<AccountPositions> accountPositions(const std::string &account,
                                                        const std::string &modelCode = {},
                                                        std::chrono::milliseconds timeout = kDefaultTimeout);

        core::Result<int> subscribeAccountPositions(std::shared_ptr<AccountPositionObserver> observer,
                                                    const std::string &account,
                                                    const std::string &modelCode = {});

        void unsubscribeAccountPositions(int subscriptionId);

        Future<AccountValues> requestAccountValues(const std::string &account, const std::string &modelCode = {},
                                                   bool ledgerAndNlv = false);

        core::Result<AccountValues> accountValues(const std::string &account, const std::string &modelCode = {},
                                                  bool ledgerAndNlv = false,
                                                  std::chrono::milliseconds timeout = kDefaultTimeout);

        core::Result<int> subscribeAccountValues(std::shared_ptr<AccountValueObserver> observer,
                                                 const std::string &account, const std::string &modelCode = {},
                                                 bool ledgerAndNlv = false);

        void unsubscribeAccountValues(int subscriptionId);

        // ---- profit and loss ----
        core::Result<int> subscribePnL(std::shared_ptr<PnLObserver> observer, const std::string &account,
                                       const std::string &modelCode = {});

        void unsubscribePnL(int subscriptionId);

        core::Result<int> subscribePositionPnL(std::shared_ptr<PositionPnLObserver> observer,
                                               const std::string &account, int conId,
                                               const std::string &modelCode = {});

        void unsubscribePositionPnL(int subscriptionId);

        bool onRequestError(const protobuf::ErrorMessage &error) override;

        void onDisconnected() override;

    private:
        // The portfolio and position feeds carry no request id.
        static constexpr int kFeedKey = 0;

        core::Sent<SummaryValues> sendSummary(const std::string &tags, const std::string &group);

        core::Sent<Portfolio> sendPortfolio(const std::string &account);

        core::Sent<Positions> sendPositions();

        core::Sent<AccountPositions> sendAccountPositions(const std::string &account, const std::string &modelCode);

        core::Sent<AccountValues> sendAccountValues(const std::string &account, const std::string &modelCode,
                                                    bool ledgerAndNlv);

        bool sendPortfolioRequest(bool subscribe, const std::string &account) const;

        bool sendPositionsRequest() const;

        void sendCancelPositions() const;

        template<typename TCancel>
        void cancel(int msgId, int reqId);

        // Registers a subscription, then sends its request.
        template<typename TObserver, typename TMessage>
        core::Result<int> subscribe(core::Subscriptions<TObserver> &subscriptions,
                                    std::shared_ptr<TObserver> observer, int msgId, TMessage &message);

        template<typename TCancel, typename TObserver>
        void unsubscribe(core::Subscriptions<TObserver> &subscriptions, int msgId, int reqId);

        template<typename TCancel, typename T>
        core::Result<T> await(core::PendingRequests<T> &pending, const core::Sent<T> &sent, int cancelMsgId,
                              std::chrono::milliseconds timeout);

        std::shared_ptr<PortfolioObserver> portfolioObserver();

        std::shared_ptr<PositionObserver> positionObserver();

        // False for leftovers of a feed for another account.
        bool isFeedAccount(const std::string &account);

        void registerHandlers(core::MessageDispatcher &dispatcher);

        void registerFeedHandlers(core::MessageDispatcher &dispatcher);

        core::IMessageSender &sender_;
        core::RequestIds &ids_;

        core::PendingRequests<SummaryValues> summaries_;
        core::PendingRequests<Portfolio> portfolios_;
        core::PendingRequests<Positions> positions_;
        core::PendingRequests<AccountPositions> accountPositions_;
        core::PendingRequests<AccountValues> accountValues_;

        core::Subscriptions<SummaryObserver> summaryObservers_;
        core::Subscriptions<AccountPositionObserver> accountPositionObservers_;
        core::Subscriptions<AccountValueObserver> accountValueObservers_;
        core::Subscriptions<PnLObserver> pnlObservers_;
        core::Subscriptions<PositionPnLObserver> positionPnlObservers_;

        std::mutex feedMutex_; // guards the members below; never held while calling an observer
        std::string feedAccount_;
        std::shared_ptr<PortfolioObserver> portfolioObserver_;
        std::shared_ptr<PositionObserver> positionObserver_;
    };
}
