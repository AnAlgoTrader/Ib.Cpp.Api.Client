#pragma once

#include "ErrorMessage.pb.h"

namespace core {
    // Errors and warnings whose id is an order id. Called on the reader thread.
    class IOrderMessageListener {
    public:
        virtual ~IOrderMessageListener() = default;

        // Returns true to consume the message, so the session observers do not see it.
        virtual bool onOrderMessage(const protobuf::ErrorMessage &message) = 0;
    };
}
