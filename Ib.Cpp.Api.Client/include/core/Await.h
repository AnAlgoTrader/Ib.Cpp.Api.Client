#pragma once

#include <chrono>

#include "core/PendingRequests.h"
#include "core/Protocol.h"

// Shared by the domain services for their request/blocking pairs.
namespace core {
    template<typename T>
    struct Sent {
        int key;
        typename PendingRequests<T>::Future future;
    };

    inline RequestError notSent() {
        return {.code = kErrNotConnected, .message = "Not connected"};
    }

    inline RequestError disconnected() {
        return {.code = kErrNotConnected, .message = "Disconnected before the reply"};
    }

    inline std::unexpected<RequestError> calledFromCallback() {
        return std::unexpected(RequestError{
            .code = kErrCalledFromCallback, .message = "Blocking request called from a callback: use requestX()"
        });
    }

    // Returns true if the request timed out here, so the caller may want to cancel it.
    template<typename T>
    bool expire(PendingRequests<T> &pending, const Sent<T> &sent, const std::chrono::milliseconds timeout) {
        if (sent.future.wait_for(timeout) == std::future_status::ready) {
            return false;
        }
        // If the reply lands between these two lines, fail() does nothing and the reply wins.
        return pending.fail(sent.key, {kErrTimeout, "Request timed out"});
    }
}
