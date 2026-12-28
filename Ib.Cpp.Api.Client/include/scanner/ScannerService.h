#pragma once

#include <chrono>
#include <memory>

#include "ScannerData.pb.h"
#include "ScannerParameters.pb.h"
#include "ScannerSubscription.pb.h"

#include "core/Await.h"
#include "core/IMessageSender.h"
#include "core/MessageDispatcher.h"
#include "core/PendingRequests.h"
#include "core/Subscriptions.h"
#include "scanner/ScannerObserver.h"

namespace scanner {
    // Market scanner. Thread-safe. x() blocks with a timeout and must not be called from a
    // callback; requestX() returns a future, which must not be waited on there.
    class ScannerService : public core::IRequestOwner {
    public:
        static constexpr std::chrono::milliseconds kDefaultTimeout{30000};

        template<typename T>
        using Future = core::PendingRequests<T>::Future;

        ScannerService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender, core::RequestIds &ids);

        // The XML listing the valid instruments, locations, scan codes and filters.
        Future<protobuf::ScannerParameters> requestParameters();

        core::Result<protobuf::ScannerParameters> parameters(std::chrono::milliseconds timeout = kDefaultTimeout);

        // One ranking; the TWS subscription is cancelled as soon as it arrives.
        Future<protobuf::ScannerData> requestScan(const protobuf::ScannerSubscription &subscription);

        core::Result<protobuf::ScannerData> scan(const protobuf::ScannerSubscription &subscription,
                                                 std::chrono::milliseconds timeout = kDefaultTimeout);

        // Rankings keep arriving until unsubscribed. Returns the subscription id.
        core::Result<int> subscribe(std::shared_ptr<ScannerObserver> observer,
                                    const protobuf::ScannerSubscription &subscription);

        void unsubscribe(int subscriptionId);

        bool onRequestError(const protobuf::ErrorMessage &error) override;

        void onDisconnected() override;

    private:
        // The parameters reply carries no request id.
        static constexpr int kParametersKey = 0;

        core::Sent<protobuf::ScannerParameters> sendParameters();

        core::Sent<protobuf::ScannerData> sendScan(const protobuf::ScannerSubscription &subscription);

        bool sendSubscription(int reqId, const protobuf::ScannerSubscription &subscription) const;

        void sendCancel(int reqId) const;

        core::IMessageSender &sender_;
        core::RequestIds &ids_;

        core::PendingRequests<protobuf::ScannerParameters> parameters_;
        core::PendingRequests<protobuf::ScannerData> scans_;
        core::Subscriptions<ScannerObserver> observers_;
    };
}
