#pragma once

#include <google/protobuf/message_lite.h>

namespace core {
    // What a domain service needs in order to send requests. Thread-safe in implementations.
    class IMessageSender {
    public:
        virtual ~IMessageSender() = default;

        // Returns false if not connected or the write failed.
        virtual bool send(int baseMsgId, const google::protobuf::MessageLite &message) = 0;
    };
}
