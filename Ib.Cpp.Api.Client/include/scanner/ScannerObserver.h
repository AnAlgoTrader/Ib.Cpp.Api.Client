#pragma once

#include "ScannerData.pb.h"
#include "core/Request.h"

// Called on the reader thread; keep it short.
namespace scanner {
    // A live scanner subscription.
    class ScannerObserver {
    public:
        virtual ~ScannerObserver() = default;

        // The whole ranking each time, not the changes.
        virtual void onData(const protobuf::ScannerData &) {
        }

        // The subscription is over: TWS rejected it or the connection closed.
        virtual void onError(const core::RequestError &) {
        }
    };
}
