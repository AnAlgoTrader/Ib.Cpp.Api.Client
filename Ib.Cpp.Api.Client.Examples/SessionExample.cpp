// Prints TWS time, accounts, user info, family codes and soft dollar tiers.
#include <iostream>

#include "IbClient.h"

namespace {
    template<typename T>
    void print(const char *name, const core::Result<T> &result) {
        if (result) {
            std::cout << name << ": " << result->ShortDebugString() << std::endl;
        } else {
            std::cerr << name << ": " << result.error().code << " " << result.error().message << std::endl;
        }
    }
}

int main() {
    IbClient client;

    if (const auto connected = client.connect(); !connected) {
        std::cerr << "connect failed: " << connected.error().message << std::endl;
        return 1;
    }

    auto &session = client.session();
    print("current time", session.currentTime());
    print("current time (ms)", session.currentTimeInMillis());
    print("managed accounts", session.managedAccounts());
    print("user info", session.userInfo());
    print("family codes", session.familyCodes());
    print("soft dollar tiers", session.softDollarTiers());
    return 0;
}
