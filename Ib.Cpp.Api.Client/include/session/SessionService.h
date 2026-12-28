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

#include "CurrentTime.pb.h"
#include "CurrentTimeInMillis.pb.h"
#include "FamilyCodes.pb.h"
#include "SoftDollarTiers.pb.h"
#include "UserInfo.pb.h"

#include "ConnectError.h"
#include "core/IConnectionListener.h"
#include "core/IMessageSender.h"
#include "core/IOrderMessageListener.h"
#include "core/MessageDispatcher.h"
#include "core/ObserverList.h"
#include "core/PendingRequests.h"
#include "core/Await.h"
#include "core/Request.h"
#include "observers/ConnectionObserver.h"

namespace session {
    // Levels of TWS's own server log.
    enum class ServerLogLevel {
        System = 1,
        Error = 2,
        Warning = 3,
        Information = 4,
        Detail = 5
    };

    // Session/connection domain: connection events, session messages, order ids and
    // small account-independent queries. x() blocks with a timeout and must not be called
    // from a callback; requestX() returns a future, which must not be waited on there.
    class SessionService : public core::IConnectionListener {
    public:
        static constexpr std::chrono::milliseconds kDefaultTimeout{30000};

        template<typename T>
        using Future = core::PendingRequests<T>::Future;

        explicit SessionService(core::MessageDispatcher &dispatcher);

        // Used to send requests. Set before connecting.
        void setSender(core::IMessageSender &sender, core::RequestIds &ids);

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

        // ---- TWS time, in seconds or milliseconds since the epoch ----
        Future<protobuf::CurrentTime> requestCurrentTime();

        core::Result<protobuf::CurrentTime> currentTime(std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<protobuf::CurrentTimeInMillis> requestCurrentTimeInMillis();

        core::Result<protobuf::CurrentTimeInMillis> currentTimeInMillis(
            std::chrono::milliseconds timeout = kDefaultTimeout);

        // ---- accounts and user ----
        // The reply also reaches onManagedAccounts().
        Future<protobuf::ManagedAccounts> requestManagedAccounts();

        core::Result<protobuf::ManagedAccounts> managedAccounts(std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<protobuf::UserInfo> requestUserInfo();

        core::Result<protobuf::UserInfo> userInfo(std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<protobuf::FamilyCodes> requestFamilyCodes();

        core::Result<protobuf::FamilyCodes> familyCodes(std::chrono::milliseconds timeout = kDefaultTimeout);

        Future<protobuf::SoftDollarTiers> requestSoftDollarTiers();

        core::Result<protobuf::SoftDollarTiers> softDollarTiers(std::chrono::milliseconds timeout = kDefaultTimeout);

        // ---- server log. Only sends: TWS does not reply. ----
        core::Result<void> setServerLogLevel(ServerLogLevel level) const;

        // Blocks until the first nextValidId, a close, or the timeout.
        std::expected<void, ConnectError> waitUntilReady(std::chrono::milliseconds timeout);

        void onOpening() override;

        void onConnectAck(const observers::ConnectAck &ack) override;

        void onLocalError(int code, const std::string &message) override;

        void onClosed() override;

    private:
        // Replies without a request id: callers in flight share one entry.
        static constexpr int kKey = 0;

        template<typename T>
        core::Sent<T> send(core::PendingRequests<T> &pending, int key, int msgId,
                           const google::protobuf::MessageLite &message);

        template<typename T>
        core::Result<T> await(core::PendingRequests<T> &pending, const core::Sent<T> &sent,
                              std::chrono::milliseconds timeout);

        core::Sent<protobuf::CurrentTime> sendCurrentTime();

        core::Sent<protobuf::CurrentTimeInMillis> sendCurrentTimeInMillis();

        core::Sent<protobuf::ManagedAccounts> sendManagedAccounts();

        core::Sent<protobuf::UserInfo> sendUserInfo();

        core::Sent<protobuf::FamilyCodes> sendFamilyCodes();

        core::Sent<protobuf::SoftDollarTiers> sendSoftDollarTiers();

        void registerQueryHandlers(core::MessageDispatcher &dispatcher);

        void onNextValidId(const protobuf::NextValidId &msg);

        void onErrorMessage(const protobuf::ErrorMessage &msg);

        core::ObserverList<observers::ConnectionObserver> observers_;
        std::vector<core::IRequestOwner *> requestOwners_;
        core::IOrderMessageListener *orderListener_ = nullptr;
        core::IMessageSender *sender_ = nullptr;
        core::RequestIds *ids_ = nullptr;

        core::PendingRequests<protobuf::CurrentTime> times_;
        core::PendingRequests<protobuf::CurrentTimeInMillis> millisTimes_;
        core::PendingRequests<protobuf::ManagedAccounts> accounts_;
        core::PendingRequests<protobuf::FamilyCodes> familyCodes_;
        core::PendingRequests<protobuf::UserInfo> userInfos_; // keyed by request id
        core::PendingRequests<protobuf::SoftDollarTiers> softDollarTiers_; // keyed by request id

        std::mutex idMutex_; // keeps the queue in the order the requests were sent
        std::deque<std::promise<core::Result<int> > > idRequests_;

        std::mutex mutex_; // guards the fields below
        std::condition_variable changed_;
        bool ready_ = false;
        bool closed_ = false;
        std::string lastError_;
    };
}
