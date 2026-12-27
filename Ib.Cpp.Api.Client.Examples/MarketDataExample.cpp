#include <chrono>
#include <iostream>
#include <string>
#include <thread>

#include "IbClient.h"

namespace {
    struct Printer : marketdata::QuoteObserver {
        void onQuote(const marketdata::Quote &quote) override {
            std::cout << "bid=" << *quote.bid << " ask=" << *quote.ask
                    << " last=" << (quote.last ? std::to_string(*quote.last) : "-")
                    << (quote.delayed ? " (delayed)" : "") << std::endl;
        }

        void onError(const core::RequestError &error) override {
            std::cerr << error.code << " " << error.message << std::endl;
        }
    };

    // Shows the warnings, such as "delayed data instead".
    struct Warnings : observers::ConnectionObserver {
        void onWarning(const protobuf::ErrorMessage &msg) override {
            std::cerr << "warning " << msg.errorcode() << " " << msg.errormsg() << std::endl;
        }
    };

    int fail(const core::RequestError &error) {
        std::cerr << error.code << " " << error.message << std::endl;
        return 1;
    }
}

int main() {
    IbClient client;
    client.session().addObserver(std::make_shared<Warnings>());

    ConnectionOptions options;

    if (const auto connected = client.connect(options); !connected) {
        std::cerr << "connect failed: " << connected.error().message << std::endl;
        return 1;
    }

    // Delayed data needs no subscription. Frozen keeps the last values when the market is closed.
    if (const auto set = client.marketData().setDataType(marketdata::DataType::DelayedFrozen); !set) {
        return fail(set.error());
    }

    protobuf::Contract contract;
    contract.set_symbol("AAPL");
    contract.set_sectype("STK");
    contract.set_exchange("SMART");
    contract.set_currency("USD");

    const auto quote = client.marketData().snapshot(contract);
    if (!quote) {
        return fail(quote.error());
    }
    std::cout << "snapshot last=" << quote->last.value_or(0) << " close=" << quote->close.value_or(0)
            << " volume=" << quote->volume << std::endl;

    const auto subscription = client.marketData().subscribeQuotes(contract, std::make_shared<Printer>());
    if (!subscription) {
        return fail(subscription.error());
    }
    std::this_thread::sleep_for(std::chrono::seconds(15));
    client.marketData().unsubscribeQuotes(*subscription);
    return 0;
}
