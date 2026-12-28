// Previews a small limit order. With --place it also places it far below the market on
// the paper Gateway, lists it and cancels it.
#include <chrono>
#include <iostream>
#include <thread>

#include "IbClient.h"

namespace {
    struct Printer : orders::OrderObserver {
        void onStatus(const protobuf::OrderStatus &status) override {
            std::cout << "order " << status.orderid() << " " << status.status() << std::endl;
        }

        void onMessage(const protobuf::ErrorMessage &msg) override {
            std::cout << "order " << msg.id() << ": " << msg.errorcode() << " " << msg.errormsg() << std::endl;
        }
    };

    int fail(const core::RequestError &error) {
        std::cerr << error.code << " " << error.message << std::endl;
        return 1;
    }
}

int main() {
    constexpr bool place = false; // change value to place the order, make sure that it is connected to a paper account

    IbClient client;
    client.orders().addObserver(std::make_shared<Printer>());

    ConnectionOptions options;

    if (const auto connected = client.connect(options); !connected) {
        std::cerr << "connect failed: " << connected.error().message << std::endl;
        return 1;
    }

    protobuf::Contract contract;
    contract.set_symbol("AAPL");
    contract.set_sectype("STK");
    contract.set_exchange("SMART");
    contract.set_currency("USD");

    protobuf::Order order;
    order.set_action("BUY");
    order.set_totalquantity("1");
    order.set_ordertype("LMT");
    order.set_lmtprice(100.0); // far below the market, so it should not fill
    order.set_tif("DAY");
    order.set_outsiderth(true);

    const auto previewId = client.session().nextOrderId();
    if (!previewId) {
        return fail(previewId.error());
    }
    if (const auto preview = client.orders().preview(*previewId, contract, order); preview) {
        const auto &state = preview->orderstate();
        std::cout << "initial margin change " << state.initmarginchange()
                << ", commission " << state.commissionandfees() << std::endl;
    } else {
        std::cerr << "preview: " << preview.error().code << " " << preview.error().message << std::endl;
    }
    if constexpr (!place)  return 0;

    const auto orderId = client.session().nextOrderId();
    if (!orderId) {
        return fail(orderId.error());
    }
    if (const auto placed = client.orders().place(*orderId, contract, order); !placed) {
        return fail(placed.error());
    }
    std::this_thread::sleep_for(std::chrono::seconds(3));

    const auto open = client.orders().openOrders();
    if (!open) {
        return fail(open.error());
    }
    std::cout << open->orders.size() << " open order(s)" << std::endl;

    if (const auto cancelled = client.orders().cancel(*orderId); !cancelled) {
        return fail(cancelled.error());
    }
    std::this_thread::sleep_for(std::chrono::seconds(3));
    return 0;
}
