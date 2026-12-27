#include <chrono>
#include <iostream>
#include <thread>

#include "IbClient.h"

namespace {
    struct Printer : news::HeadlineObserver {
        void onHeadline(const protobuf::TickNews &tick) override {
            std::cout << "live " << tick.providercode() << " " << tick.headline() << std::endl;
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

    ConnectionOptions options;
    options.port = 4002; // Gateway paper
    options.clientId = 1;
    if (const auto connected = client.connect(options); !connected) {
        std::cerr << "connect failed: " << connected.error().message << std::endl;
        return 1;
    }

    const auto providers = client.news().providers();
    if (!providers) {
        return fail(providers.error());
    }
    news::ProviderCodes codes;
    for (const auto &provider: *providers) {
        std::cout << provider.providercode() << " " << provider.providername() << std::endl;
        codes.push_back(provider.providercode());
    }
    if (codes.empty()) {
        std::cerr << "no news providers for this account" << std::endl;
        return 1;
    }

    protobuf::Contract contract;
    contract.set_symbol("AAPL");
    contract.set_sectype("STK");
    contract.set_exchange("SMART");
    contract.set_currency("USD");
    const auto details = client.contracts().details(contract);
    if (!details) {
        return fail(details.error());
    }
    if (details->empty()) {
        return 1;
    }

    const auto headlines = client.news().headlines({
        .conId = details->front().contract().conid(), .providerCodes = codes
    });
    if (!headlines) {
        return fail(headlines.error());
    }
    for (const auto &item: headlines->items) {
        std::cout << item.time() << " " << item.providercode() << " " << item.headline() << std::endl;
    }
    if (!headlines->items.empty()) {
        const auto &latest = headlines->items.front();
        const auto article = client.news().article(latest.providercode(), latest.articleid());
        if (!article) {
            return fail(article.error());
        }
        std::cout << article->articletext() << std::endl;
    }

    const auto subscription = client.news().subscribeHeadlines(contract, codes, std::make_shared<Printer>());
    if (!subscription) {
        return fail(subscription.error());
    }
    std::this_thread::sleep_for(std::chrono::seconds(30));
    client.news().unsubscribeHeadlines(*subscription);
    return 0;
}
