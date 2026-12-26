#include "core/Connection.h"

#include <system_error>

#include <google/protobuf/message_lite.h>

#include "StartApiRequest.pb.h"
#include "core/MessageFramer.h"
#include "core/Protocol.h"

namespace core {
    namespace {
        // Which connection, if any, the current thread is the reader of.
        thread_local const Connection *tlsReaderOf = nullptr;

        std::unexpected<ConnectError> failure(const int code, std::string message) {
            return std::unexpected(ConnectError{.code = code, .message = std::move(message)});
        }
    }

    Connection::Connection(const MessageDispatcher &dispatcher, IConnectionListener &listener)
        : dispatcher_(dispatcher), listener_(listener) {
    }

    Connection::~Connection() {
        disconnect();
    }

    std::expected<void, ConnectError> Connection::connect(const ConnectionOptions &options) {
        if (onReaderThread()) {
            return failure(kErrConnectFail, "connect() cannot be called from a callback");
        }

        std::lock_guard lifecycle(lifecycleMutex_);
        if (state_.load() == State::Connected) {
            return failure(kErrAlreadyConnected, "Already connected");
        }
        stopReaderLocked(); // left over from a connection that was dropped
        state_.store(State::Connecting);

        const auto fail = [this](const int code, std::string message) {
            closeSocketLocked();
            state_.store(State::Disconnected);
            return failure(code, std::move(message));
        };

        std::string error;
        {
            std::lock_guard sendLock(sendMutex_);
            if (!transport_.open(options.host, options.port, options.connectTimeout, error)) {
                state_.store(State::Disconnected);
                return failure(kErrConnectFail, error);
            }
            transport_.setSendTimeout(options.sendTimeout);
        }
        transport_.setReceiveTimeout(options.handshakeTimeout);

        if (!transport_.sendAll(MessageFramer::buildHandshake(options.connectOptions), error)) {
            return fail(kErrSocketException, error);
        }

        std::string body;
        if (!transport_.receiveFrame(body, error)) {
            return fail(kErrSocketException, "Handshake failed: " + error);
        }

        observers::ConnectAck ack;
        if (!MessageFramer::parseConnectAck(body, ack)) {
            return fail(kErrBadMessage, "Malformed connect ack");
        }
        if (ack.serverVersion < kMinProtobufServerVer || ack.serverVersion > kMaxClientVer) {
            return fail(kErrUnsupportedVersion,
                        "Unsupported TWS/Gateway server version " + std::to_string(ack.serverVersion) +
                        " (supported: " + std::to_string(kMinProtobufServerVer) + ".." +
                        std::to_string(kMaxClientVer) + ")");
        }

        // After the handshake an idle socket is normal.
        transport_.setReceiveTimeout(std::chrono::milliseconds::zero());

        serverVersion_.store(ack.serverVersion);
        listener_.onOpening();

        protobuf::StartApiRequest request;
        if (options.clientId >= 0) {
            request.set_clientid(options.clientId);
        }
        if (!options.optionalCapabilities.empty()) {
            request.set_optionalcapabilities(options.optionalCapabilities);
        }
        {
            // Held across both steps so no other thread can send ahead of StartApi.
            std::lock_guard sendLock(sendMutex_);
            if (transport_.sendAll(MessageFramer::buildProtobufRequest(kOutStartApi, request.SerializeAsString()),
                                   error)) {
                state_.store(State::Connected);
            }
        }
        if (state_.load() != State::Connected) {
            return fail(kErrSocketException, "Failed to send StartApiRequest: " + error);
        }

        try {
            reader_ = std::thread(&Connection::readLoop, this, std::move(ack));
        } catch (const std::system_error &e) {
            return fail(kErrConnectFail, std::string("Could not start reader thread: ") + e.what());
        }
        return {};
    }

    void Connection::disconnect() {
        if (onReaderThread()) {
            // Cannot join ourselves. The socket stays valid until another thread joins us.
            state_.store(State::Closing);
            transport_.shutdown();
            return;
        }
        std::lock_guard lifecycle(lifecycleMutex_);
        stopReaderLocked();
    }

    bool Connection::isConnected() const {
        return state_.load() == State::Connected;
    }

    bool Connection::onReaderThread() const {
        return tlsReaderOf == this;
    }

    bool Connection::send(const int baseMsgId, const google::protobuf::MessageLite &message) {
        std::string payload;
        if (!message.SerializeToString(&payload) || payload.size() + kRawIntLen > kMaxMsgLen) {
            return false;
        }
        const std::string frame = MessageFramer::buildProtobufRequest(baseMsgId, payload);

        std::lock_guard sendLock(sendMutex_);
        if (state_.load() != State::Connected) {
            return false;
        }
        if (std::string error; !transport_.sendAll(frame, error)) {
            // A partial frame may be on the wire, so the stream is unusable.
            // The reader thread sees the shutdown and reports the close.
            transport_.shutdown();
            return false;
        }
        return true;
    }

    void Connection::stopReaderLocked() {
        if (reader_.joinable()) {
            state_.store(State::Closing);
            transport_.shutdown(); // wakes recv and any blocked send
            reader_.join();
        }
        closeSocketLocked();
        state_.store(State::Disconnected);
    }

    void Connection::closeSocketLocked() {
        std::lock_guard sendLock(sendMutex_);
        transport_.close();
    }

    void Connection::readLoop(const observers::ConnectAck& ack) {
        tlsReaderOf = this;
        listener_.onConnectAck(ack);

        std::string body; // reused, so steady-state reads do not allocate
        std::string error;
        while (state_.load() == State::Connected) {
            if (!transport_.receiveFrame(body, error)) {
                break;
            }

            int msgId = 0;
            if (!MessageFramer::readMsgId(body, msgId)) {
                listener_.onLocalError(kErrBadMessage, "Missing message id");
                continue;
            }
            if (!isProtobufMsgId(msgId)) {
                continue; // protobuf-only client: ignore legacy string messages
            }

            const int baseMsgId = fromProtobufMsgId(msgId);
            if (const std::string_view payload(body.data() + kRawIntLen, body.size() - kRawIntLen); dispatcher_.dispatch(baseMsgId, payload) == DispatchResult::ParseError) {
                listener_.onLocalError(kErrBadMessage,
                                       "Could not parse message id " + std::to_string(baseMsgId));
            }
            // UnknownId is ignored: the domain is not implemented yet.
        }

        // If the state is still Connected, nobody asked for this close.
        if (auto expected = State::Connected; state_.compare_exchange_strong(expected, State::Disconnected)) {
            transport_.shutdown();
            listener_.onLocalError(kErrSocketException, error.empty() ? "Connection closed" : error);
        }
        listener_.onClosed();
        tlsReaderOf = nullptr;
    }
}
