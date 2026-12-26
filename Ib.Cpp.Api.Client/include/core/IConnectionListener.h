#pragma once

#include <string>
#include "observers/ConnectionObserver.h"

namespace core {
    // How core::Connection reports what happens on the wire.
    class IConnectionListener {
    public:
        virtual ~IConnectionListener() = default;

        // Called inside connect() before the reader thread starts. Reset per-connection
        // state here. Must not call back into the connection or run user code.
        virtual void onOpening() = 0;

        // Everything below is called on the reader thread.
        virtual void onConnectAck(const observers::ConnectAck &ack) = 0;

        virtual void onLocalError(int code, const std::string &message) = 0;

        // Exactly once for every connection that reached the reader thread.
        virtual void onClosed() = 0;
    };
}
