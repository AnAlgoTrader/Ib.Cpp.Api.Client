#pragma once

#include <string>

#include "ErrorMessage.pb.h"
#include "ManagedAccounts.pb.h"
#include "NextValidId.pb.h"

namespace observers {
    struct ConnectAck {
        int serverVersion = 0;
        std::string twsTime;
    };

    // Session/connection domain callbacks. All API payloads are protobuf messages.
    // Callbacks run on the connection's reader thread.
    class ConnectionObserver {
    public:
        virtual ~ConnectionObserver() = default;

        // Result of the v100+ handshake.
        virtual void onConnectAck(const ConnectAck & /*ack*/) {
        }

        // Sent by TWS after StartApiRequest.
        virtual void onNextValidId(const protobuf::NextValidId & /*msg*/) {
        }

        virtual void onManagedAccounts(const protobuf::ManagedAccounts & /*msg*/) {
        }

        // Informational TWS status messages (e.g. farm connection is OK), classified by code.
        virtual void onNotification(const protobuf::ErrorMessage & /*msg*/) {
        }

        // Non-fatal TWS warnings (e.g. connectivity restored with data loss).
        virtual void onWarning(const protobuf::ErrorMessage & /*msg*/) {
        }

        // True TWS errors, local client errors and unrecognized codes.
        // Failures of connect() itself are returned by connect(), not reported here.
        virtual void onError(const protobuf::ErrorMessage & /*msg*/) {
        }

        virtual void onConnectionClosed() {
        }
    };
}
