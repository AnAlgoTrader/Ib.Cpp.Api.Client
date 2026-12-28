// Prints the top percentage gainers among US stocks.
#include <iostream>

#include "IbClient.h"

int main() {
    IbClient client;

    if (const auto connected = client.connect(); !connected) {
        std::cerr << "connect failed: " << connected.error().message << std::endl;
        return 1;
    }

    protobuf::ScannerSubscription subscription;
    subscription.set_instrument("STK");
    subscription.set_locationcode("STK.US.MAJOR");
    subscription.set_scancode("TOP_PERC_GAIN");
    subscription.set_numberofrows(10);

    const auto result = client.scanner().scan(subscription);
    if (!result) {
        std::cerr << result.error().code << " " << result.error().message << std::endl;
        return 1;
    }
    for (const auto &element: result->scannerdataelement()) {
        std::cout << element.rank() << " " << element.contract().symbol() << std::endl;
    }
    return 0;
}
