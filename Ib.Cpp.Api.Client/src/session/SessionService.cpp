#include "session/SessionService.h"

#include "IdsRequest.pb.h"

#include "core/Await.h"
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
                observers_.notify([&](observers::ConnectionObserver &o) { o.onManagedAccounts(msg); });
            });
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

    void SessionService::setSender(core::IMessageSender &sender) {
        sender_ = &sender;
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
        for (auto *owner: requestOwners_) {
            owner->onDisconnected();
        }
        observers_.notify([](observers::ConnectionObserver &o) { o.onConnectionClosed(); });
    }
}
