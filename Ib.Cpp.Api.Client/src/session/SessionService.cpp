#include "session/SessionService.h"

#include "CurrentTimeInMillisRequest.pb.h"
#include "CurrentTimeRequest.pb.h"
#include "FamilyCodesRequest.pb.h"
#include "IdsRequest.pb.h"
#include "ManagedAccountsRequest.pb.h"
#include "SetServerLogLevelRequest.pb.h"
#include "SoftDollarTiersRequest.pb.h"
#include "UserInfoRequest.pb.h"

#include "core/MessageCodes.h"
#include "core/Protocol.h"

namespace session {
    namespace {
        long long nowMillis() {
            return std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::system_clock::now().time_since_epoch())
                    .count();
        }
    }

    SessionService::SessionService(core::MessageDispatcher &dispatcher) {
        dispatcher.on<protobuf::NextValidId>(core::kInNextValidId, [this](const protobuf::NextValidId &msg) {
            onNextValidId(msg);
        });
        dispatcher.on<protobuf::ManagedAccounts>(
            core::kInManagedAccounts, [this](const protobuf::ManagedAccounts &msg) {
                accounts_.update(kKey, [&](protobuf::ManagedAccounts &value) { value = msg; });
                accounts_.complete(kKey);
                observers_.notify([&](observers::ConnectionObserver &o) { o.onManagedAccounts(msg); });
            });
        registerQueryHandlers(dispatcher);
        dispatcher.on<protobuf::ErrorMessage>(core::kInErrorMsg, [this](const protobuf::ErrorMessage &msg) {
            onErrorMessage(msg);
        });
    }

    void SessionService::addObserver(std::shared_ptr<observers::ConnectionObserver> observer) {
        observers_.add(std::move(observer));
    }

    void SessionService::removeObserver(const std::shared_ptr<observers::ConnectionObserver> &observer) {
        observers_.remove(observer);
    }

    void SessionService::addRequestOwner(core::IRequestOwner &owner) {
        requestOwners_.push_back(&owner);
    }

    void SessionService::setOrderMessageListener(core::IOrderMessageListener &listener) {
        orderListener_ = &listener;
    }

    void SessionService::setSender(core::IMessageSender &sender, core::RequestIds &ids) {
        sender_ = &sender;
        ids_ = &ids;
    }

    // ---- queries ------------------------------------------------------------------

    void SessionService::registerQueryHandlers(core::MessageDispatcher &dispatcher) {
        dispatcher.on<protobuf::CurrentTime>(core::kInCurrentTime, [this](const protobuf::CurrentTime &msg) {
            times_.update(kKey, [&](protobuf::CurrentTime &value) { value = msg; });
            times_.complete(kKey);
        });
        dispatcher.on<protobuf::CurrentTimeInMillis>(
            core::kInCurrentTimeInMillis, [this](const protobuf::CurrentTimeInMillis &msg) {
                millisTimes_.update(kKey, [&](protobuf::CurrentTimeInMillis &value) { value = msg; });
                millisTimes_.complete(kKey);
            });
        dispatcher.on<protobuf::FamilyCodes>(core::kInFamilyCodes, [this](const protobuf::FamilyCodes &msg) {
            familyCodes_.update(kKey, [&](protobuf::FamilyCodes &value) { value = msg; });
            familyCodes_.complete(kKey);
        });
        dispatcher.on<protobuf::UserInfo>(core::kInUserInfo, [this](const protobuf::UserInfo &msg) {
            userInfos_.update(msg.reqid(), [&](protobuf::UserInfo &value) { value = msg; });
            userInfos_.complete(msg.reqid());
        });
        dispatcher.on<protobuf::SoftDollarTiers>(
            core::kInSoftDollarTiers, [this](const protobuf::SoftDollarTiers &msg) {
                softDollarTiers_.update(msg.reqid(), [&](protobuf::SoftDollarTiers &value) { value = msg; });
                softDollarTiers_.complete(msg.reqid());
            });
    }

    // The entry is registered before sending, so a fast reply cannot be missed.
    template<typename T>
    core::Sent<T> SessionService::send(core::PendingRequests<T> &pending, const int key, const int msgId,
                                       const google::protobuf::MessageLite &message) {
        auto [future, added] = pending.add(key);
        if (added && (sender_ == nullptr || !sender_->send(msgId, message))) {
            pending.fail(key, core::notSent());
        }
        return {.key = key, .future = future};
    }

    template<typename T>
    core::Result<T> SessionService::await(core::PendingRequests<T> &pending, const core::Sent<T> &sent,
                                          const std::chrono::milliseconds timeout) {
        core::expire(pending, sent, timeout); // TWS has no cancel for these
        return sent.future.get();
    }

    core::Sent<protobuf::CurrentTime> SessionService::sendCurrentTime() {
        return send(times_, kKey, core::kOutCurrentTime, protobuf::CurrentTimeRequest{});
    }

    core::Sent<protobuf::CurrentTimeInMillis> SessionService::sendCurrentTimeInMillis() {
        return send(millisTimes_, kKey, core::kOutCurrentTimeInMillis, protobuf::CurrentTimeInMillisRequest{});
    }

    core::Sent<protobuf::ManagedAccounts> SessionService::sendManagedAccounts() {
        return send(accounts_, kKey, core::kOutManagedAccounts, protobuf::ManagedAccountsRequest{});
    }

    core::Sent<protobuf::FamilyCodes> SessionService::sendFamilyCodes() {
        return send(familyCodes_, kKey, core::kOutFamilyCodes, protobuf::FamilyCodesRequest{});
    }

    core::Sent<protobuf::UserInfo> SessionService::sendUserInfo() {
        const int reqId = ids_ != nullptr ? ids_->next() : core::kFirstRequestId;
        protobuf::UserInfoRequest message;
        message.set_reqid(reqId);
        return send(userInfos_, reqId, core::kOutUserInfo, message);
    }

    core::Sent<protobuf::SoftDollarTiers> SessionService::sendSoftDollarTiers() {
        const int reqId = ids_ != nullptr ? ids_->next() : core::kFirstRequestId;
        protobuf::SoftDollarTiersRequest message;
        message.set_reqid(reqId);
        return send(softDollarTiers_, reqId, core::kOutSoftDollarTiers, message);
    }

    SessionService::Future<protobuf::CurrentTime> SessionService::requestCurrentTime() {
        return sendCurrentTime().future;
    }

    core::Result<protobuf::CurrentTime> SessionService::currentTime(const std::chrono::milliseconds timeout) {
        if (sender_ != nullptr && sender_->onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(times_, sendCurrentTime(), timeout);
    }

    SessionService::Future<protobuf::CurrentTimeInMillis> SessionService::requestCurrentTimeInMillis() {
        return sendCurrentTimeInMillis().future;
    }

    core::Result<protobuf::CurrentTimeInMillis> SessionService::currentTimeInMillis(const std::chrono::milliseconds timeout) {
        if (sender_ != nullptr && sender_->onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(millisTimes_, sendCurrentTimeInMillis(), timeout);
    }

    SessionService::Future<protobuf::ManagedAccounts> SessionService::requestManagedAccounts() {
        return sendManagedAccounts().future;
    }

    core::Result<protobuf::ManagedAccounts> SessionService::managedAccounts(const std::chrono::milliseconds timeout) {
        if (sender_ != nullptr && sender_->onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(accounts_, sendManagedAccounts(), timeout);
    }

    SessionService::Future<protobuf::UserInfo> SessionService::requestUserInfo() {
        return sendUserInfo().future;
    }

    core::Result<protobuf::UserInfo> SessionService::userInfo(const std::chrono::milliseconds timeout) {
        if (sender_ != nullptr && sender_->onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(userInfos_, sendUserInfo(), timeout);
    }

    SessionService::Future<protobuf::FamilyCodes> SessionService::requestFamilyCodes() {
        return sendFamilyCodes().future;
    }

    core::Result<protobuf::FamilyCodes> SessionService::familyCodes(const std::chrono::milliseconds timeout) {
        if (sender_ != nullptr && sender_->onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(familyCodes_, sendFamilyCodes(), timeout);
    }

    SessionService::Future<protobuf::SoftDollarTiers> SessionService::requestSoftDollarTiers() {
        return sendSoftDollarTiers().future;
    }

    core::Result<protobuf::SoftDollarTiers> SessionService::softDollarTiers(const std::chrono::milliseconds timeout) {
        if (sender_ != nullptr && sender_->onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(softDollarTiers_, sendSoftDollarTiers(), timeout);
    }

    core::Result<void> SessionService::setServerLogLevel(const ServerLogLevel level) const {
        protobuf::SetServerLogLevelRequest message;
        message.set_loglevel(static_cast<int>(level));
        if (sender_ == nullptr || !sender_->send(core::kOutSetServerLogLevel, message)) {
            return std::unexpected(core::notSent());
        }
        return {};
    }

    std::shared_future<core::Result<int> > SessionService::requestNextOrderId() {
        std::promise<core::Result<int> > promise;
        auto future = promise.get_future().share();
        protobuf::IdsRequest message;
        message.set_numids(1); // required, but has no effect

        std::lock_guard lock(idMutex_);
        if (sender_ == nullptr || !sender_->send(core::kOutReqIds, message)) {
            promise.set_value(std::unexpected(core::notSent()));
        } else {
            idRequests_.push_back(std::move(promise));
        }
        return future;
    }

    core::Result<int> SessionService::nextOrderId(const std::chrono::milliseconds timeout) {
        if (sender_ != nullptr && sender_->onReaderThread()) {
            return core::calledFromCallback();
        }
        // A request that times out stays queued, so its late reply is not handed to the next one.
        const auto future = requestNextOrderId();
        if (future.wait_for(timeout) != std::future_status::ready) {
            return std::unexpected(core::RequestError{.code = core::kErrTimeout, .message = "Request timed out"});
        }
        return future.get();
    }

    std::expected<void, ConnectError> SessionService::waitUntilReady(const std::chrono::milliseconds timeout) {
        std::unique_lock lock(mutex_);
        changed_.wait_for(lock, timeout, [this] { return ready_ || closed_; });
        if (ready_ && !closed_) {
            return {};
        }
        std::string message = closed_ ? "Connection closed before nextValidId" : "Timed out waiting for nextValidId";
        if (!lastError_.empty()) {
            message += " (last error: " + lastError_ + ")";
        }
        return std::unexpected(ConnectError{.code = core::kErrConnectFail, .message = std::move(message)});
    }

    void SessionService::onOpening() {
        std::lock_guard lock(mutex_);
        ready_ = false;
        closed_ = false;
        lastError_.clear();
    }

    void SessionService::onConnectAck(const observers::ConnectAck &ack) {
        observers_.notify([&](observers::ConnectionObserver &o) { o.onConnectAck(ack); });
    }

    void SessionService::onNextValidId(const protobuf::NextValidId &msg) {
        // Replies arrive in the order the requests were sent.
        {
            std::lock_guard lock(idMutex_);
            if (!idRequests_.empty()) {
                idRequests_.front().set_value(msg.orderid());
                idRequests_.pop_front();
            }
        }

        observers_.notify([&](observers::ConnectionObserver &o) { o.onNextValidId(msg); });

        {
            std::lock_guard lock(mutex_);
            ready_ = true;
        }
        changed_.notify_all();
    }

    void SessionService::onErrorMessage(const protobuf::ErrorMessage &msg) {
        // Order ids are small and positive; request ids start at kFirstRequestId.
        if (orderListener_ != nullptr && msg.id() > 0 && msg.id() < core::kFirstRequestId &&
            orderListener_->onOrderMessage(msg)) {
            return;
        }
        switch (core::classifyMessage(msg)) {
            case core::MessageSeverity::Notification:
                observers_.notify([&](observers::ConnectionObserver &o) { o.onNotification(msg); });
                break;
            case core::MessageSeverity::Warning:
                observers_.notify([&](observers::ConnectionObserver &o) { o.onWarning(msg); });
                break;
            case core::MessageSeverity::Error: {
                // An error for a pending request goes to its caller, not to onError.
                if (msg.id() >= core::kFirstRequestId) {
                    const core::RequestError error{.code = msg.errorcode(), .message = msg.errormsg()};
                    if (userInfos_.fail(msg.id(), error) || softDollarTiers_.fail(msg.id(), error)) {
                        return;
                    }
                    for (auto *owner: requestOwners_) {
                        if (owner->onRequestError(msg)) {
                            return;
                        }
                    }
                }
                {
                    std::lock_guard lock(mutex_);
                    lastError_ = std::to_string(msg.errorcode()) + " " + msg.errormsg();
                }
                observers_.notify([&](observers::ConnectionObserver &o) { o.onError(msg); });
                break;
            }
        }
    }

    void SessionService::onLocalError(const int code, const std::string &message) {
        protobuf::ErrorMessage msg;
        msg.set_id(core::kNoValidId);
        msg.set_errortime(nowMillis());
        msg.set_errorcode(code);
        msg.set_errormsg(message);
        onErrorMessage(msg);
    }

    void SessionService::onClosed() {
        {
            std::lock_guard lock(mutex_);
            closed_ = true;
        }
        changed_.notify_all();
        {
            std::lock_guard lock(idMutex_);
            for (auto &request: idRequests_) {
                request.set_value(std::unexpected(core::disconnected()));
            }
            idRequests_.clear();
        }
        const auto error = core::disconnected();
        times_.failAll(error);
        millisTimes_.failAll(error);
        accounts_.failAll(error);
        familyCodes_.failAll(error);
        userInfos_.failAll(error);
        softDollarTiers_.failAll(error);
        for (auto *owner: requestOwners_) {
            owner->onDisconnected();
        }
        observers_.notify([](observers::ConnectionObserver &o) { o.onConnectionClosed(); });
    }
}
