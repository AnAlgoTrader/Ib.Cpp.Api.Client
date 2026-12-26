#pragma once

#include <atomic>
#include <expected>
#include <mutex>
#include <thread>

#include "ConnectError.h"
#include "ConnectionOptions.h"
#include "core/IConnectionListener.h"
#include "core/IMessageSender.h"
#include "core/MessageDispatcher.h"
#include "core/SocketTransport.h"

namespace core {
    // Owns the socket, the reader thread and the send lock.
    //
    // Threading rules:
    //  - connect() and disconnect() may be called from any thread.
    //  - Callbacks run on the reader thread; keep them short.
    //  - From a callback, send() and disconnect() are allowed, connect() is rejected.
    //  - Do not destroy the connection from a callback.
    class Connection : public IMessageSender {
    public:
        Connection(const MessageDispatcher &dispatcher, IConnectionListener &listener);

        ~Connection() override;

        Connection(const Connection &) = delete;

        Connection &operator=(const Connection &) = delete;

        std::expected<void, ConnectError> connect(const ConnectionOptions &options);

        // From another thread: returns after the reader thread has finished.
        // From a callback: only requests the shutdown and returns at once.
        void disconnect();

        [[nodiscard]] bool isConnected() const;

        [[nodiscard]] bool onReaderThread() const override;

        [[nodiscard]] int serverVersion() const override { return serverVersion_.load(); }

        bool send(int baseMsgId, const google::protobuf::MessageLite &message) override;

    private:
        enum class State { Disconnected, Connecting, Connected, Closing };

        void stopReaderLocked();

        void closeSocketLocked();

        void readLoop(const observers::ConnectAck& ack);

        const MessageDispatcher &dispatcher_;
        IConnectionListener &listener_;
        SocketTransport transport_;

        std::mutex lifecycleMutex_; // serializes connect/disconnect; never held during callbacks
        std::mutex sendMutex_;      // keeps frames whole; also guards open/close of the socket
        std::thread reader_;
        std::atomic<State> state_{State::Disconnected};
        std::atomic<int> serverVersion_{0};
    };
}
