#pragma once

#include <expected>

#include "account/AccountService.h"
#include "ConnectError.h"
#include "ConnectionOptions.h"
#include "contracts/ContractService.h"
#include "core/Connection.h"
#include "core/MessageDispatcher.h"
#include "history/HistoryService.h"
#include "marketdata/MarketDataService.h"
#include "news/NewsService.h"
#include "orders/OrderService.h"
#include "scanner/ScannerService.h"
#include "session/SessionService.h"

// Composition root: wires the connection to the domain services and exposes them.
// Domain methods live on the services (client.session(), later client.orders(), ...).
class IbClient {
public:
    IbClient();

    ~IbClient();

    IbClient(const IbClient &) = delete;

    IbClient &operator=(const IbClient &) = delete;

    // Returns once the session is ready (nextValidId received). Not callable from a callback.
    std::expected<void, ConnectError> connect(const ConnectionOptions &options = {});

    void disconnect();

    [[nodiscard]] bool isConnected() const;

    [[nodiscard]] session::SessionService &session() { return session_; }

    [[nodiscard]] contracts::ContractService &contracts() { return contracts_; }

    [[nodiscard]] history::HistoryService &history() { return history_; }

    [[nodiscard]] news::NewsService &news() { return news_; }

    [[nodiscard]] account::AccountService &account() { return account_; }

    [[nodiscard]] marketdata::MarketDataService &marketData() { return marketData_; }

    [[nodiscard]] orders::OrderService &orders() { return orders_; }

    [[nodiscard]] scanner::ScannerService &scanner() { return scanner_; }

private:
    // Order matters: each member uses the ones declared before it.
    core::MessageDispatcher dispatcher_;
    session::SessionService session_;
    core::Connection connection_;
    core::RequestIds requestIds_;
    contracts::ContractService contracts_;
    history::HistoryService history_;
    news::NewsService news_;
    account::AccountService account_;
    marketdata::MarketDataService marketData_;
    orders::OrderService orders_;
    scanner::ScannerService scanner_;
};
