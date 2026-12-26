#pragma once

#include <atomic>
#include <expected>
#include <string>

#include "ErrorMessage.pb.h"

namespace core {
    struct RequestError {
        int code = 0; // TWS error code, or a local code from core/Protocol.h
        std::string message;
    };

    template<typename T>
    using Result = std::expected<T, RequestError>;

    // TWS reports request errors and order errors through the same "id" field, so request
    // ids live in their own range, far above any order id.
    inline constexpr int kFirstRequestId = 1'000'000'000;

    class RequestIds {
    public:
        int next() { return next_.fetch_add(1); }

    private:
        std::atomic<int> next_{kFirstRequestId};
    };

    // A domain service with requests in flight. Both calls arrive on the reader thread.
    class IRequestOwner {
    public:
        virtual ~IRequestOwner() = default;

        // Returns true if the error belonged to one of this owner's requests.
        virtual bool onRequestError(const protobuf::ErrorMessage &error) = 0;

        virtual void onDisconnected() = 0;
    };
}
