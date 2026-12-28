#include "scanner/ScannerService.h"

#include <utility>

#include "CancelScannerSubscription.pb.h"
#include "ScannerParametersRequest.pb.h"
#include "ScannerSubscriptionRequest.pb.h"

#include "core/Protocol.h"
#include "core/SafeCall.h"

namespace scanner {
    ScannerService::ScannerService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender,
                                   core::RequestIds &ids)
        : sender_(sender), ids_(ids) {
        dispatcher.on<protobuf::ScannerParameters>(
            core::kInScannerParameters, [this](const protobuf::ScannerParameters &msg) {
                parameters_.update(kParametersKey, [&](protobuf::ScannerParameters &value) { value = msg; });
                parameters_.complete(kParametersKey);
            });
        dispatcher.on<protobuf::ScannerData>(core::kInScannerData, [this](const protobuf::ScannerData &msg) {
            if (scans_.contains(msg.reqid())) {
                scans_.update(msg.reqid(), [&](protobuf::ScannerData &value) { value = msg; });
                sendCancel(msg.reqid()); // before the caller wakes up
                scans_.complete(msg.reqid());
                return;
            }
            if (const auto observer = observers_.find(msg.reqid())) {
                core::safeCall([&] { observer->onData(msg); });
            }
        });
    }

    core::Sent<protobuf::ScannerParameters> ScannerService::sendParameters() {
        auto [future, added] = parameters_.add(kParametersKey);
        if (added && !sender_.send(core::kOutScannerParameters, protobuf::ScannerParametersRequest{})) {
            parameters_.fail(kParametersKey, core::notSent());
        }
        return {.key = kParametersKey, .future = future};
    }

    bool ScannerService::sendSubscription(const int reqId, const protobuf::ScannerSubscription &subscription) const {
        protobuf::ScannerSubscriptionRequest message;
        message.set_reqid(reqId);
        *message.mutable_scannersubscription() = subscription;
        return sender_.send(core::kOutScannerSubscription, message);
    }

    void ScannerService::sendCancel(const int reqId) const {
        protobuf::CancelScannerSubscription message;
        message.set_reqid(reqId);
        sender_.send(core::kOutCancelScannerSubscription, message);
    }

    core::Sent<protobuf::ScannerData> ScannerService::sendScan(const protobuf::ScannerSubscription &subscription) {
        const int reqId = ids_.next();
        auto [future, added] = scans_.add(reqId);
        if (!sendSubscription(reqId, subscription)) {
            scans_.fail(reqId, core::notSent());
        }
        return {.key = reqId, .future = future};
    }

    ScannerService::Future<protobuf::ScannerParameters> ScannerService::requestParameters() {
        return sendParameters().future;
    }

    core::Result<protobuf::ScannerParameters> ScannerService::parameters(const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        const auto sent = sendParameters();
        core::expire(parameters_, sent, timeout); // TWS has no cancel for this
        return sent.future.get();
    }

    ScannerService::Future<protobuf::ScannerData> ScannerService::requestScan(
        const protobuf::ScannerSubscription &subscription) {
        return sendScan(subscription).future;
    }

    core::Result<protobuf::ScannerData> ScannerService::scan(const protobuf::ScannerSubscription &subscription,
                                                             const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        const auto sent = sendScan(subscription);
        if (core::expire(scans_, sent, timeout)) {
            sendCancel(sent.key);
        }
        return sent.future.get();
    }

    core::Result<int> ScannerService::subscribe(std::shared_ptr<ScannerObserver> observer,
                                                const protobuf::ScannerSubscription &subscription) {
        if (!observer) {
            return std::unexpected(core::RequestError{
                .code = core::kErrInvalidArgument, .message = "Observer is null"
            });
        }
        const int reqId = ids_.next();
        observers_.add(reqId, std::move(observer)); // before sending, so no reply is missed
        if (!sendSubscription(reqId, subscription)) {
            observers_.take(reqId);
            return std::unexpected(core::notSent());
        }
        return reqId;
    }

    void ScannerService::unsubscribe(const int subscriptionId) {
        if (observers_.take(subscriptionId)) {
            sendCancel(subscriptionId);
        }
    }

    bool ScannerService::onRequestError(const protobuf::ErrorMessage &error) {
        const core::RequestError requestError{.code = error.errorcode(), .message = error.errormsg()};
        if (scans_.fail(error.id(), requestError)) {
            return true;
        }
        if (const auto observer = observers_.take(error.id())) {
            core::safeCall([&] { observer->onError(requestError); });
            return true;
        }
        return false;
    }

    void ScannerService::onDisconnected() {
        const auto error = core::disconnected();
        parameters_.failAll(error);
        scans_.failAll(error);
        for (const auto &observer: observers_.takeAll()) {
            core::safeCall([&] { observer->onError(error); });
        }
    }
}
