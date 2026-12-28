#pragma once

#include <chrono>
#include <condition_variable>
#include <deque>
#include <expected>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "ConnectError.h"
#include "core/IConnectionListener.h"
#include "core/IMessageSender.h"
#include "core/IOrderMessageListener.h"
#include "core/MessageDispatcher.h"
#include "core/ObserverList.h"
#include "core/Request.h"
#include "observers/ConnectionObserver.h"

namespace session {
    // Session/connection domain: connection events, session messages, order ids.
    class SessionService : public core::IConnectionListener {
    public:
        static constexpr std::chrono::milliseconds kDefaultTimeout{30000};

        explicit SessionService(core::MessageDispatcher &dispatcher);

        // Used to send requests. Set before connecting.
        void setSender(core::IMessageSender &sender);

        void addObserver(std::shared_ptr<observers::ConnectionObserver> observer);

        void removeObserver(const std::shared_ptr<observers::ConnectionObserver> &observer);

        // Routes request errors and disconnects to a service. Register before connecting;
        // the owner must outlive the connection.
        void addRequestOwner(core::IRequestOwner &owner);

        // Receives errors and warnings about orders. Register before connecting.
        void setOrderMessageListener(core::IOrderMessageListener &listener);

        // Asks TWS for the next valid order id (reqIds). The library keeps no counter:
        // ask before each new order, and place it before asking again. Asking does not
        // reserve the id, so callers on several threads must coordinate.
        [[nodiscard]] core::Result<int> nextOrderId(std::chrono::milliseconds timeout = kDefaultTimeout);

        // The same without blocking. The reply also reaches onNextValidId(); from a
        // callback, use that, as waiting on the future there would deadlock.
        std::shared_future<core::Result<int> > requestNextOrderId();

        // Blocks until the first nextValidId, a close, or the timeout.
        std::expected<void, ConnectError> waitUntilReady(std::chrono::milliseconds timeout);

        void onOpening() override;

        void onConnectAck(const observers::ConnectAck &ack) override;

        void onLocalError(int code, const std::string &message) override;

        void onClosed() override;

    private:
        void onNextValidId(const protobuf::NextValidId &msg);

        void onErrorMessage(const protobuf::ErrorMessage &msg);

        core::ObserverList<observers::ConnectionObserver> observers_;
        std::vector<core::IRequestOwner *> requestOwners_;
        core::IOrderMessageListener *orderListener_ = nullptr;
        core::IMessageSender *sender_ = nullptr;

        std::mutex idMutex_; // keeps the queue in the order the requests were sent
        std::deque<std::promise<core::Result<int> > > idRequests_;

        std::mutex mutex_; // guards the fields below
        std::condition_variable changed_;
        bool ready_ = false;
        bool closed_ = false;
        std::string lastError_;
    };
}
