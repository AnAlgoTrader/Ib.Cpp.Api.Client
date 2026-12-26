#include <chrono>
#include <iostream>
#include <thread>

#include "IbClient.h"

namespace {
    void print(const protobuf::HistoricalDataBar &bar) {
        std::cout << bar.date() << " O=" << bar.open() << " H=" << bar.high() << " L=" << bar.low()
                << " C=" << bar.close() << " V=" << bar.volume() << std::endl;
    }

    struct Printer : history::BarObserver {
        void onHistory(const history::BarSeries &series) override {
            std::cout << "history: " << series.bars.size() << " bars" << std::endl;
        }

        void onBarUpdate(const protobuf::HistoricalDataBar &bar) override { print(bar); }

        void onError(const core::RequestError &error) override {
            std::cerr << error.code << " " << error.message << std::endl;
        }
    };
}

int main() {
    IbClient client;

    ConnectionOptions options;
    options.port = 4002; // Gateway paper
    options.clientId = 1;
    if (const auto connected = client.connect(options); !connected) {
        std::cerr << "connect failed: " << connected.error().message << std::endl;
        return 1;
    }

    history::BarsRequest request;
    request.contract.set_symbol("AAPL");
    request.contract.set_sectype("STK");
    request.contract.set_exchange("SMART");
    request.contract.set_currency("USD");
    request.duration = "2 D";

    const auto series = client.history().bars(request);
    if (!series) {
        std::cerr << series.error().code << " " << series.error().message << std::endl;
        return 1;
    }
    for (const auto &bar: series->bars) {
        print(bar);
    }

    // Live 5-second bars for half a minute.
    request.duration = "300 S";
    request.barSize = "5 secs";
    const auto subscription = client.history().subscribeBars(request, std::make_shared<Printer>());
    if (!subscription) {
        std::cerr << subscription.error().message << std::endl;
        return 1;
    }
    std::this_thread::sleep_for(std::chrono::seconds(30));
    client.history().unsubscribeBars(*subscription);
    return 0;
}
