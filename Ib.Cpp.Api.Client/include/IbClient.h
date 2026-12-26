#pragma once

#include <expected>

#include "ConnectError.h"
#include "ConnectionOptions.h"
#include "core/Connection.h"
#include "core/MessageDispatcher.h"
#include "session/SessionService.h"

// Composition root: wires the connection to the domain services and exposes them.
// Domain methods live on the services (client.session(), later client.orders(), ...).
class IbClient {
public:
    IbClient();

    ~IbClient();

    IbClient(const IbClient &) = delete;

    IbClient &operator=(const IbClient &) = delete;

    // Returns once the session is ready (nextValidId received). Not callable from a callback.
    std::expected<void, ConnectError> connect(const ConnectionOptions &options = {});

    void disconnect();

    [[nodiscard]] bool isConnected() const;

    [[nodiscard]] session::SessionService &session() { return session_; }

private:
    // Order matters: the connection uses the dispatcher and the session service.
    core::MessageDispatcher dispatcher_;
    session::SessionService session_;
    core::Connection connection_;
};
