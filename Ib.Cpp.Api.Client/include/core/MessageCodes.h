#pragma once

#include <utility>

#include "ErrorMessage.pb.h"

namespace core {
    // IBKR delivers errors, warnings and informational notifications through the same
    // ErrorMessage stream. Classification is based on the public code
    // table: https://www.interactivebrokers.com/docs/tws-api/doc/error/codes
    enum class MessageSeverity {
        Notification,
        Warning,
        Error
    };

    // Data-only mapping of IBKR/TWS error codes to severity.
    // Update this table when IBKR adds or reclassifies codes; classification logic stays the same.
    // Codes not listed here default to Error (fail-safe).
    class ErrorCodeCatalog {
    public:
        using Entry = std::pair<int, MessageSeverity>;

        // Add new IBKR codes here (data only). Unknown codes default to Error.
        static constexpr Entry kEntries[] = {
            // Expected status notifications on connect and during normal operation
            {1102, MessageSeverity::Notification}, // Connectivity restored - data maintained
            {2104, MessageSeverity::Notification}, // Market data farm connection is OK
            {2106, MessageSeverity::Notification}, // Historical data farm is connected
            {2107, MessageSeverity::Notification}, // Historical data farm connection is inactive
            {2108, MessageSeverity::Notification}, // Market data farm connection is inactive
            {2119, MessageSeverity::Notification}, // Market data farm is connecting
            {2120, MessageSeverity::Notification}, // HMDS (historical data) farm is connecting
            {2158, MessageSeverity::Notification}, // Sec-def data farm connection is OK
            {2159, MessageSeverity::Notification}, // Sec-def data farm is inactive
            {2160, MessageSeverity::Notification}, // Sec-def data farm is connecting

            // Non-fatal connectivity/system/order messages that may require action.
            {202,   MessageSeverity::Warning}, // Order cancelled
            {317,   MessageSeverity::Warning}, // Market depth reset: empty the book, updates continue
            {399,   MessageSeverity::Warning}, // Order message, e.g. it will wait for the market to open
            {404,   MessageSeverity::Warning}, // Order held while shares are located
            {1101,  MessageSeverity::Warning}, // Connectivity restored - data lost (resubmit subscriptions)
            {1300,  MessageSeverity::Warning}, // TWS socket port has been reset, connection will be dropped
            {2100,  MessageSeverity::Warning}, // API client has been unsubscribed from account data
            {2103,  MessageSeverity::Warning}, // Market data farm connection is broken
            {2105,  MessageSeverity::Warning}, // Historical data farm connection is broken
            {2109,  MessageSeverity::Warning}, // Order attribute ignored
            {2110,  MessageSeverity::Warning}, // Connectivity between TWS and server is broken, will be restored
            {2137,  MessageSeverity::Warning}, // Cross side warning
            {2148,  MessageSeverity::Warning}, // Account margin warning
            {2152,  MessageSeverity::Warning}, // Some depth exchanges need more subscriptions
            {2157,  MessageSeverity::Warning}, // Sec-def data farm connection is broken
            {2168,  MessageSeverity::Warning}, // ETrade only not supported warning
            {2169,  MessageSeverity::Warning}, // Firm quote only not supported warning
            {2174,  MessageSeverity::Warning}, // Date-time given without a time zone
            {2176,  MessageSeverity::Warning}, // Fractional sizes trimmed for this API version
            {2186,  MessageSeverity::Warning}, // Delayed market data used instead (real-time needs subscription)
            {2187,  MessageSeverity::Warning}, // Generic tick data not available with delayed market data
            {10090, MessageSeverity::Warning}, // Part of the market data is not subscribed; the rest still arrives
            {10167, MessageSeverity::Warning}, // Showing delayed market data instead
        };

        static constexpr MessageSeverity classify(const int errorCode) {
            for (const auto &[code, severity] : kEntries) {
                if (code == errorCode) {
                    return severity;
                }
            }
            // Unknown codes are reported as errors (fail-safe).
            return MessageSeverity::Error;
        }
    };

    inline MessageSeverity classifyMessage(const int errorCode) {
        return ErrorCodeCatalog::classify(errorCode);
    }

    inline MessageSeverity classifyMessage(const protobuf::ErrorMessage &msg) {
        return classifyMessage(msg.has_errorcode() ? msg.errorcode() : 0);
    }
}
