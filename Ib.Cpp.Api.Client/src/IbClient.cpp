#include "IbClient.h"

IbClient::IbClient()
    : session_(dispatcher_),
      connection_(dispatcher_, session_),
      contracts_(dispatcher_, connection_, requestIds_),
      history_(dispatcher_, connection_, requestIds_),
      news_(dispatcher_, connection_, requestIds_),
      account_(dispatcher_, connection_, requestIds_),
      marketData_(dispatcher_, connection_, requestIds_),
      orders_(dispatcher_, connection_, requestIds_),
      scanner_(dispatcher_, connection_, requestIds_) {
    session_.setSender(connection_, requestIds_);
    session_.addRequestOwner(contracts_);
    session_.addRequestOwner(history_);
    session_.addRequestOwner(news_);
    session_.addRequestOwner(account_);
    session_.addRequestOwner(marketData_);
    session_.addRequestOwner(orders_);
    session_.addRequestOwner(scanner_);
    session_.setOrderMessageListener(orders_);
}

IbClient::~IbClient() {
    // Stop the reader thread while every service is still alive.
    connection_.disconnect();
}

std::expected<void, ConnectError> IbClient::connect(const ConnectionOptions &options) {
    if (auto opened = connection_.connect(options); !opened) {
        return opened;
    }
    auto ready = session_.waitUntilReady(options.readyTimeout);
    if (!ready) {
        connection_.disconnect();
    }
    return ready;
}

void IbClient::disconnect() {
    connection_.disconnect();
}

bool IbClient::isConnected() const {
    return connection_.isConnected();
}
