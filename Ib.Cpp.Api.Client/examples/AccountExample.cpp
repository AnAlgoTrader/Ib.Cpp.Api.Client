#include <chrono>
#include <iostream>
#include <thread>

#include "IbClient.h"

namespace {
    struct Printer : account::PnLObserver {
        void onPnL(const protobuf::PnL &pnl) override {
            std::cout << "PnL daily=" << pnl.dailypnl() << " unrealized=" << pnl.unrealizedpnl() << std::endl;
        }

        void onError(const core::RequestError &error) override {
            std::cerr << error.code << " " << error.message << std::endl;
        }
    };

    int fail(const core::RequestError &error) {
        std::cerr << error.code << " " << error.message << std::endl;
        return 1;
    }
}

int main() {
    IbClient client;
    const ConnectionOptions options;

    if (const auto connected = client.connect(options); !connected) {
        std::cerr << "connect failed: " << connected.error().message << std::endl;
        return 1;
    }

    const auto summary = client.account().summary();
    if (!summary) {
        return fail(summary.error());
    }
    for (const auto &item: *summary) {
        std::cout << item.account() << " " << item.tag() << " = " << item.value() << " " << item.currency()
                << std::endl;
    }
    if (summary->empty()) {
        return 1;
    }
    const std::string account = summary->front().account();

    const auto portfolio = client.account().portfolio(account);
    if (!portfolio) {
        return fail(portfolio.error());
    }
    std::cout << portfolio->values.size() << " account values, updated " << portfolio->updateTime << std::endl;
    for (const auto &item: portfolio->positions) {
        std::cout << item.contract().symbol() << " " << item.position() << " value=" << item.marketvalue()
                << std::endl;
    }

    const auto positions = client.account().positions();
    if (!positions) {
        return fail(positions.error());
    }
    for (const auto &item: *positions) {
        std::cout << item.account() << " " << item.contract().symbol() << " " << item.position()
                << " @ " << item.avgcost() << std::endl;
    }

    const auto pnl = client.account().subscribePnL(std::make_shared<Printer>(), account);
    if (!pnl) {
        return fail(pnl.error());
    }
    std::this_thread::sleep_for(std::chrono::seconds(10));
    client.account().unsubscribePnL(*pnl);
    return 0;
}
