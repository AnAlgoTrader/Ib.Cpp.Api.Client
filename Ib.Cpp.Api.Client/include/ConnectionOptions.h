#pragma once

#include <chrono>
#include <string>

struct ConnectionOptions {
    std::string host = "127.0.0.1";
    int port = 4002; // TWS paper. TWS live: 7496, Gateway paper: 4002, Gateway live: 4001.
    int clientId = 0;
    std::string optionalCapabilities;
    std::string connectOptions;

    std::chrono::milliseconds connectTimeout{3000};   // TCP connect, per resolved address
    std::chrono::milliseconds handshakeTimeout{5000}; // server's connect ack
    std::chrono::milliseconds readyTimeout{10000};    // nextValidId after StartApi
    std::chrono::milliseconds sendTimeout{5000};      // a stalled send drops the connection
};
