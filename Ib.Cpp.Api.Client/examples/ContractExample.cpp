#include <iostream>

#include "IbClient.h"

int main() {
    IbClient client;

    ConnectionOptions options;
    options.port = 4002; // Gateway paper
    options.clientId = 1;
    if (const auto connected = client.connect(options); !connected) {
        std::cerr << "connect failed: " << connected.error().message << std::endl;
        return 1;
    }

    protobuf::Contract contract;
    contract.set_symbol("AAPL");
    contract.set_sectype("STK");
    contract.set_exchange("SMART");
    contract.set_currency("USD");

    const auto details = client.contracts().details(contract);
    if (!details) {
        std::cerr << details.error().code << " " << details.error().message << std::endl;
        return 1;
    }
    for (const auto &data: *details) {
        std::cout << data.contract().conid() << " " << data.contractdetails().longname()
                << " minTick=" << data.contractdetails().mintick()
                << " rules=" << data.contractdetails().marketruleids() << std::endl;
    }
    return 0;
}
