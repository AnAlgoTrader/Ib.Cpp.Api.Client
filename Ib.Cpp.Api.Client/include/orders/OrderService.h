#pragma once

#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "CompletedOrder.pb.h"
#include "Contract.pb.h"
#include "ExecutionFilter.pb.h"
#include "Order.pb.h"
#include "OrderCancel.pb.h"

#include "core/Await.h"
#include "core/IMessageSender.h"
#include "core/IOrderMessageListener.h"
#include "core/MessageDispatcher.h"
#include "core/ObserverList.h"
#include "core/PendingRequests.h"
#include "orders/OrderObserver.h"

namespace orders {
    struct OpenOrders {
        std::vector<protobuf::OpenOrder> orders;
        std::vector<protobuf::OrderStatus> statuses; // latest per order
    };

    struct Executions {
        std::vector<protobuf::ExecutionDetails> details;
        // Matched to details by execId. One that arrives late reaches only the observers.
        std::vector<protobuf::CommissionAndFeesReport> commissions;
    };

    using CompletedOrders = std::vector<protobuf::CompletedOrder>;

    enum class OpenOrdersScope {
        ThisClient, // placed with this clientId
        AllClients  // also other clients and TWS
    };

    enum class ExerciseAction {
        Exercise = 1,
        Lapse = 2
    };

    // Orders and executions. Thread-safe. Events arrive at the observers.
    //
    // place(), modify() and cancel() only send: success means the request left, not that
    // TWS accepted it. They are allowed from a callback. The blocking calls are not.
    //
    // TWS rejects orders while "Read-Only API" is enabled in its settings.
    class OrderService : public core::IRequestOwner, public core::IOrderMessageListener {
    public:
        static constexpr std::chrono::milliseconds kDefaultTimeout{30000};

        template<typename T>
        using Future = core::PendingRequests<T>::Future;

        OrderService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender, core::RequestIds &ids);

        void addObserver(std::shared_ptr<OrderObserver> observer);

        void removeObserver(const std::shared_ptr<OrderObserver> &observer);

        // ---- placing ----
        // orderId comes from session().nextOrderId(). An order without "transmit" set is transmitted; set it
        // false to hold one back, e.g. the parent of a bracket until its last child.
        core::Result<void> place(int orderId, const protobuf::Contract &contract, const protobuf::Order &order) const;

        // Replaces a working order of this client. Send the whole order, not just the changes.
        core::Result<void> modify(int orderId, const protobuf::Contract &contract, const protobuf::Order &order) const;

        core::Result<void> cancel(int orderId, const protobuf::OrderCancel &details = {}) const;

        // Cancels EVERY open order on the account, including those placed in TWS by hand.
        core::Result<void> cancelAll() const;

        // Margin and commission impact of an order, without placing it (a "what-if").
        // While it is pending, its order id cannot be used to place or preview another order.
        Future<protobuf::OpenOrder> requestPreview(int orderId, const protobuf::Contract &contract,
                                                   const protobuf::Order &order);

        core::Result<protobuf::OpenOrder> preview(int orderId, const protobuf::Contract &contract,
                                                  const protobuf::Order &order,
                                                  std::chrono::milliseconds timeout = kDefaultTimeout);

        // ---- queries ----
        Future<OpenOrders> requestOpenOrders(OpenOrdersScope scope = OpenOrdersScope::ThisClient);

        core::Result<OpenOrders> openOrders(OpenOrdersScope scope = OpenOrdersScope::ThisClient,
                                            std::chrono::milliseconds timeout = kDefaultTimeout);

        // Filled and canceled orders. apiOnly leaves out those entered by hand.
        Future<CompletedOrders> requestCompletedOrders(bool apiOnly = false);

        core::Result<CompletedOrders> completedOrders(bool apiOnly = false,
                                                      std::chrono::milliseconds timeout = kDefaultTimeout);

        // Fills since midnight by default.
        Future<Executions> requestExecutions(const protobuf::ExecutionFilter &filter = {});

        core::Result<Executions> executions(const protobuf::ExecutionFilter &filter = {},
                                            std::chrono::milliseconds timeout = kDefaultTimeout);

        // ---- other ----
        // Gives orders entered in TWS an id so they can be managed. Requires clientId 0.
        core::Result<void> bindManualOrders(bool enabled) const;

        // Messages about this exercise carry orderId.
        core::Result<void> exerciseOptions(int orderId, const protobuf::Contract &option, ExerciseAction action,
                                           int quantity,
                                          const std::string &account, bool overrideDefault = false) const;

        bool onRequestError(const protobuf::ErrorMessage &error) override;

        bool onOrderMessage(const protobuf::ErrorMessage &message) override;

        void onDisconnected() override;

    private:
        // These replies carry no request id: one shared entry each.
        static constexpr int kKey = 0;

        core::Result<void> sendOrder(int orderId, const protobuf::Contract &contract, protobuf::Order order) const;

        core::Sent<protobuf::OpenOrder> sendPreview(int orderId, const protobuf::Contract &contract,
                                                    protobuf::Order order);

        core::Sent<OpenOrders> sendOpenOrders(OpenOrdersScope scope);

        core::Sent<CompletedOrders> sendCompletedOrders(bool apiOnly);

        core::Sent<Executions> sendExecutions(const protobuf::ExecutionFilter &filter);

        template<typename T>
        core::Result<T> await(core::PendingRequests<T> &pending, const core::Sent<T> &sent,
                              std::chrono::milliseconds timeout);

        template<typename Func>
        void notify(Func &&func) const;

        void registerOrderHandlers(core::MessageDispatcher &dispatcher);

        void registerExecutionHandlers(core::MessageDispatcher &dispatcher);

        core::IMessageSender &sender_;
        core::RequestIds &ids_;

        core::ObserverList<OrderObserver> observers_;

        core::PendingRequests<protobuf::OpenOrder> previews_; // keyed by order id
        core::PendingRequests<OpenOrders> openOrders_;
        core::PendingRequests<CompletedOrders> completedOrders_;
        core::PendingRequests<Executions> executions_;

        std::mutex queryMutex_; // guards the arguments of the shared queries
        OpenOrdersScope openOrdersScope_ = OpenOrdersScope::ThisClient;
        bool completedApiOnly_ = false;
    };
}
