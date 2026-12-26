#pragma once

namespace core {
    // What a domain service needs in order to send requests. Thread-safe in implementations.
    class IMessageSender {
    public:
        virtual ~IMessageSender() = default;

        // Returns false if not connected or to write failed.
        virtual bool send(int baseMsgId, const google::protobuf::MessageLite &message) = 0;
    };
}
