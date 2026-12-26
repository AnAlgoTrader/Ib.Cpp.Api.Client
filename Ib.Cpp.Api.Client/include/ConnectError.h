#pragma once

#include <string>

struct ConnectError {
    int code = 0; // TWS-style error code (see core/Protocol.h)
    std::string message;
};
