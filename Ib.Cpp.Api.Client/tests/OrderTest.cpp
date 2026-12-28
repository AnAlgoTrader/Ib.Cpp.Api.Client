// Orders and executions against the fake TWS.
#include <atomic>

#include "FakeTws.h"

#include "AllOpenOrdersRequest.pb.h"
#include "AutoOpenOrdersRequest.pb.h"
#include "CancelOrderRequest.pb.h"
#include "CompletedOrdersEnd.pb.h"
#include "CompletedOrdersRequest.pb.h"
#include "ExecutionDetailsEnd.pb.h"
#include "ExecutionRequest.pb.h"
#include "ExerciseOptionsRequest.pb.h"
#include "GlobalCancelRequest.pb.h"
#include "OpenOrdersEnd.pb.h"
#include "OpenOrdersRequest.pb.h"
#include "PlaceOrderRequest.pb.h"

using namespace fake;

namespace {
    // Reads one request, checks its message id and returns it decoded.
    template<typename T>
    T expect(const int fd, const int msgId) {
        std::string body;
        CHECK(readFrame(fd, body));
        CHECK(core::fromProtobufMsgId(static_cast<int>(core::MessageFramer::readBigEndian32(body.data()))) == msgId);
        T message;
        CHECK(message.ParseFromString(body.substr(4)));
        return message;
    }

    void sendError(const int fd, const int id, const int code) {
        protobuf::ErrorMessage error;
        error.set_id(id);
        error.set_errorcode(code);
        error.set_errormsg("test");
        writeMessage(fd, core::kInErrorMsg, error);
    }

    protobuf::OpenOrder openOrder(const int orderId, const bool whatIf = false) {
        protobuf::OpenOrder msg;
        msg.set_orderid(orderId);
        msg.mutable_order()->set_permid(orderId + 1000);
        msg.mutable_order()->set_whatif(whatIf);
        return msg;
    }

    void sendStatus(const int fd, const int orderId) {
        protobuf::OrderStatus status;
        status.set_orderid(orderId);
        status.set_permid(orderId + 1000);
        status.set_status("Submitted");
        writeMessage(fd, core::kInOrderStatus, status);
    }

    void sendFill(const int fd, const int reqId, const std::string &execId) {
        protobuf::ExecutionDetails details;
        details.set_reqid(reqId);
        details.mutable_execution()->set_execid(execId);
        writeMessage(fd, core::kInExecutionDetails, details);
        protobuf::CommissionAndFeesReport commission;
        commission.set_execid(execId);
        writeMessage(fd, core::kInCommissionAndFees, commission);
    }

    struct Recorder : orders::OrderObserver {
        std::atomic<int> open{0}, status{0}, fills{0}, commissions{0}, message{0}, disconnects{0};
        void onOpenOrder(const protobuf::OpenOrder &) override { ++open; }
        void onStatus(const protobuf::OrderStatus &) override { ++status; }
        void onExecution(const protobuf::ExecutionDetails &) override { ++fills; }
        void onCommission(const protobuf::CommissionAndFeesReport &) override { ++commissions; }
        void onMessage(const protobuf::ErrorMessage &msg) override { message = msg.errorcode(); }
        void onDisconnected() override { ++disconnects; }
    };

    void placesModifiesAndCancels() {
        std::atomic done{false};
        const FakeTws server([&](const int fd) {
            sendNextValidId(fd, 100);
            const auto placed = expect<protobuf::PlaceOrderRequest>(fd, core::kOutPlaceOrder);
            CHECK(placed.orderid() == 100 && placed.order().transmit() && placed.order().exemptcode() == -1);
            writeMessage(fd, core::kInOpenOrder, openOrder(100));
            sendStatus(fd, 100);
            sendError(fd, 100, 399);
            sendFill(fd, -1, "live");

            const auto held = expect<protobuf::PlaceOrderRequest>(fd, core::kOutPlaceOrder);
            CHECK(held.orderid() == 101 && held.order().has_transmit() && !held.order().transmit());
            CHECK(expect<protobuf::PlaceOrderRequest>(fd, core::kOutPlaceOrder).orderid() == 100);
            CHECK(expect<protobuf::CancelOrderRequest>(fd, core::kOutCancelOrder).orderid() == 100);
            expect<protobuf::GlobalCancelRequest>(fd, core::kOutGlobalCancel);
            CHECK(expect<protobuf::AutoOpenOrdersRequest>(fd, core::kOutAutoOpenOrders).autobind());
            const auto exercise = expect<protobuf::ExerciseOptionsRequest>(fd, core::kOutExerciseOptions);
            CHECK(exercise.orderid() == 102 && exercise.exerciseaction() == 2 && exercise.exercisequantity() == 3);
            done = true;
        });
        IbClient client;
        const auto recorder = std::make_shared<Recorder>();
        client.orders().addObserver(recorder);
        CHECK(!client.orders().place(100, {}, {})); // not connected: nothing sent
        CHECK(!client.session().nextOrderId());
        CHECK(client.connect(server.options()));
        auto &orders = client.orders();

        CHECK(orders.place(100, {}, {}));
        CHECK(eventually([&] {
            return recorder->open == 1 && recorder->status == 1 && recorder->message == 399 &&
                   recorder->fills == 1 && recorder->commissions == 1;
        }));

        protobuf::Order held;
        held.set_transmit(false);
        CHECK(orders.place(101, {}, held));
        protobuf::Order whatIf;
        whatIf.set_whatif(true);
        CHECK(!orders.place(102, {}, whatIf));
        CHECK(!orders.modify(100, {}, whatIf));
        CHECK(orders.modify(100, {}, {}));
        CHECK(orders.cancel(100));
        CHECK(orders.cancelAll());
        CHECK(orders.bindManualOrders(true));
        CHECK(!orders.exerciseOptions(102, {}, orders::ExerciseAction::Lapse, 0, "DU1"));
        CHECK(orders.exerciseOptions(102, {}, orders::ExerciseAction::Lapse, 3, "DU1"));
        CHECK(eventually([&] { return done.load(); }));
    }

    void previewsWithoutPlacing() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd, 100);
            auto request = expect<protobuf::PlaceOrderRequest>(fd, core::kOutPlaceOrder);
            CHECK(request.order().whatif() && request.order().transmit());
            sendError(fd, request.orderid(), 399); // warning: the preview goes on
            auto reply = openOrder(request.orderid(), true);
            reply.mutable_orderstate()->set_initmarginchange(50);
            writeMessage(fd, core::kInOpenOrder, reply);

            request = expect<protobuf::PlaceOrderRequest>(fd, core::kOutPlaceOrder);
            sendError(fd, request.orderid(), 201);

            // Left unanswered until the client has tried to reuse its id.
            request = expect<protobuf::PlaceOrderRequest>(fd, core::kOutPlaceOrder);
            expect<protobuf::CancelOrderRequest>(fd, core::kOutCancelOrder);
            writeMessage(fd, core::kInOpenOrder, openOrder(request.orderid(), true));
        });
        IbClient client;
        const auto recorder = std::make_shared<Recorder>();
        client.orders().addObserver(recorder);
        CHECK(client.connect(server.options()));

        protobuf::Order order;
        order.set_transmit(false);
        const auto preview = client.orders().preview(100, {}, order);
        CHECK(preview && preview->orderstate().initmarginchange() == 50);
        const auto refused = client.orders().preview(101, {}, order);
        CHECK(!refused && refused.error().code == 201);
        const auto pending = client.orders().requestPreview(102, {}, order);
        CHECK(!client.orders().place(102, {}, {}));
        CHECK(!client.orders().preview(102, {}, order));
        CHECK(client.orders().cancel(1)); // lets the server answer
        CHECK(pending.get());
        CHECK(recorder->open == 0); // previews are not orders
    }

    void answersQueries() {
        const FakeTws server([](const int fd) {
            sendNextValidId(fd);
            expect<protobuf::OpenOrdersRequest>(fd, core::kOutOpenOrders);
            writeMessage(fd, core::kInOpenOrder, openOrder(1));
            sendStatus(fd, 1);
            writeMessage(fd, core::kInOpenOrder, openOrder(1)); // repeated: listed once
            sendStatus(fd, 1);
            writeMessage(fd, core::kInOpenOrdersEnd, protobuf::OpenOrdersEnd{});

            expect<protobuf::AllOpenOrdersRequest>(fd, core::kOutAllOpenOrders);
            writeMessage(fd, core::kInOpenOrdersEnd, protobuf::OpenOrdersEnd{});

            CHECK(expect<protobuf::CompletedOrdersRequest>(fd, core::kOutCompletedOrders).apionly());
            writeMessage(fd, core::kInCompletedOrder, protobuf::CompletedOrder{});
            writeMessage(fd, core::kInCompletedOrdersEnd, protobuf::CompletedOrdersEnd{});

            const auto request = expect<protobuf::ExecutionRequest>(fd, core::kOutExecutions);
            sendFill(fd, request.reqid(), "a");
            protobuf::ExecutionDetailsEnd end;
            end.set_reqid(request.reqid());
            writeMessage(fd, core::kInExecutionDetailsEnd, end);

            sendError(fd, expect<protobuf::ExecutionRequest>(fd, core::kOutExecutions).reqid(), 321);

            expect<protobuf::OpenOrdersRequest>(fd, core::kOutOpenOrders);
            shutdown(fd, SHUT_RDWR);
        });
        IbClient client;
        const auto recorder = std::make_shared<Recorder>();
        client.orders().addObserver(recorder);
        CHECK(client.connect(server.options()));
        auto &orders = client.orders();

        const auto open = orders.openOrders();
        CHECK(open && open->orders.size() == 1 && open->statuses.size() == 1);
        const auto all = orders.openOrders(orders::OpenOrdersScope::AllClients);
        CHECK(all && all->orders.empty());
        const auto completed = orders.completedOrders(true);
        CHECK(completed && completed->size() == 1);
        const auto fills = orders.executions();
        CHECK(fills && fills->details.size() == 1 && fills->commissions.size() == 1);
        CHECK(recorder->fills == 0); // history is not a live fill
        const auto refused = orders.executions();
        CHECK(!refused && refused.error().code == 321);
        const auto dropped = orders.openOrders();
        CHECK(!dropped && dropped.error().code == core::kErrNotConnected);
        CHECK(eventually([&] { return recorder->disconnects == 1; }));
        CHECK(!orders.cancel(1));
    }
}

int main() {
    placesModifiesAndCancels();
    previewsWithoutPlacing();
    answersQueries();
    std::cout << "all tests passed\n";
}
