#pragma once

namespace google::protobuf {
    class MessageLite;
}

namespace core {
    // What a domain service needs in order to send requests. Thread-safe in implementations.
    class IMessageSender {
    public:
        virtual ~IMessageSender() = default;

        // Returns false if not connected or the write event failed.
        virtual bool send(int baseMsgId, const google::protobuf::MessageLite &message) = 0;

        // True on the thread that delivers replies, where blocking would deadlock.
        [[nodiscard]] virtual bool onReaderThread() const = 0;

        // Of the current connection, 0 before the first one.
        [[nodiscard]] virtual int serverVersion() const = 0;
    };
}
