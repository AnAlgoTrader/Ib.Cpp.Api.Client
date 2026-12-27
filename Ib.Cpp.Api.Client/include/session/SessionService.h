#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <expected>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "ConnectError.h"
#include "core/IConnectionListener.h"
#include "core/IOrderMessageListener.h"
#include "core/MessageDispatcher.h"
#include "core/ObserverList.h"
#include "core/Request.h"
#include "observers/ConnectionObserver.h"

namespace session {
    // Session/connection domain: connection events, session messages, order ids.
    class SessionService : public core::IConnectionListener {
    public:
        explicit SessionService(core::MessageDispatcher &dispatcher);

        void addObserver(std::shared_ptr<observers::ConnectionObserver> observer);

        void removeObserver(const std::shared_ptr<observers::ConnectionObserver> &observer);

        // Routes request errors and disconnects to a service. Register before connecting;
        // the owner must outlive the connection.
        void addRequestOwner(core::IRequestOwner &owner);

        // Receives errors and warnings about orders. Register before connecting.
        void setOrderMessageListener(core::IOrderMessageListener &listener);

        // Reserves and returns the next order id. Valid once connect() has succeeded.
        [[nodiscard]] int nextOrderId();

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
        std::atomic<int> nextOrderId_{0};

        std::mutex mutex_; // guards the fields below
        std::condition_variable changed_;
        bool ready_ = false;
        bool closed_ = false;
        std::string lastError_;
    };
}
