#include "orders/OrderService.h"

#include <algorithm>
#include <utility>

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

#include "core/MessageCodes.h"
#include "core/Protocol.h"

namespace orders {
    namespace {
        constexpr const char *kPreviewPending = "A preview with this order id is in flight";

        std::unexpected<core::RequestError> invalid(const char *message) {
            return std::unexpected(core::RequestError{.code = core::kErrInvalidArgument, .message = message});
        }

        // A future that has already failed, for requests that are never sent.
        template<typename T>
        core::Sent<T> rejected(const char *message) {
            std::promise<core::Result<T> > promise;
            promise.set_value(invalid(message));
            return {.key = 0, .future = promise.get_future().share()};
        }

        // Replaces the entry for the same order. Both ids, as either one alone can be 0.
        template<typename T, typename Id>
        void upsert(std::vector<T> &items, const T &item, Id id) {
            const auto it = std::ranges::find_if(items, [&](const T &other) { return id(other) == id(item); });
            if (it == items.end()) {
                items.push_back(item);
            } else {
                *it = item;
            }
        }
    }

    OrderService::OrderService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender,
                               core::RequestIds &ids)
        : sender_(sender), ids_(ids) {
        registerOrderHandlers(dispatcher);
        registerExecutionHandlers(dispatcher);
    }

    void OrderService::addObserver(std::shared_ptr<OrderObserver> observer) {
        observers_.add(std::move(observer));
    }

    void OrderService::removeObserver(const std::shared_ptr<OrderObserver> &observer) {
        observers_.remove(observer);
    }

    template<typename Func>
    void OrderService::notify(Func &&func) const {
        observers_.notify(std::forward<Func>(func));
    }

    // ---- incoming -----------------------------------------------------------------

    void OrderService::registerOrderHandlers(core::MessageDispatcher &dispatcher) {
        dispatcher.on<protobuf::OpenOrder>(core::kInOpenOrder, [this](const protobuf::OpenOrder &msg) {
            if (previews_.contains(msg.orderid())) {
                previews_.update(msg.orderid(), [&](protobuf::OpenOrder &value) { value = msg; });
                previews_.complete(msg.orderid());
                return;
            }
            if (msg.order().whatif()) {
                return; // a preview that already timed out
            }
            openOrders_.update(kKey, [&](OpenOrders &open) {
                upsert(open.orders, msg, [](const auto &o) { return std::pair(o.order().permid(), o.orderid()); });
            });
            notify([&](OrderObserver &o) { o.onOpenOrder(msg); });
        });
        dispatcher.on<protobuf::OrderStatus>(core::kInOrderStatus, [this](const protobuf::OrderStatus &msg) {
            if (previews_.contains(msg.orderid())) {
                return;
            }
            openOrders_.update(kKey, [&](OpenOrders &open) {
                upsert(open.statuses, msg, [](const auto &s) { return std::pair(s.permid(), s.orderid()); });
            });
            notify([&](OrderObserver &o) { o.onStatus(msg); });
        });
        dispatcher.on<protobuf::OpenOrdersEnd>(core::kInOpenOrdersEnd, [this](const protobuf::OpenOrdersEnd &) {
            openOrders_.complete(kKey);
        });
        dispatcher.on<protobuf::OrderBound>(core::kInOrderBound, [this](const protobuf::OrderBound &msg) {
            notify([&](OrderObserver &o) { o.onBound(msg); });
        });
        dispatcher.on<protobuf::CompletedOrder>(core::kInCompletedOrder, [this](const protobuf::CompletedOrder &msg) {
            completedOrders_.update(kKey, [&](CompletedOrders &list) { list.push_back(msg); });
        });
        dispatcher.on<protobuf::CompletedOrdersEnd>(
            core::kInCompletedOrdersEnd, [this](const protobuf::CompletedOrdersEnd &) {
                completedOrders_.complete(kKey);
            });
    }

    void OrderService::registerExecutionHandlers(core::MessageDispatcher &dispatcher) {
        // Live fills carry no request id (-1); replies to executions() carry ours.
        dispatcher.on<protobuf::ExecutionDetails>(
            core::kInExecutionDetails, [this](const protobuf::ExecutionDetails &msg) {
                if (msg.reqid() >= core::kFirstRequestId) {
                    executions_.update(msg.reqid(), [&](Executions &result) { result.details.push_back(msg); });
                    return;
                }
                notify([&](OrderObserver &o) { o.onExecution(msg); });
            });
        dispatcher.on<protobuf::ExecutionDetailsEnd>(
            core::kInExecutionDetailsEnd, [this](const protobuf::ExecutionDetailsEnd &msg) {
                executions_.complete(msg.reqid());
            });
        // Carries only an execId, so it goes to the observers and to any query that has it.
        dispatcher.on<protobuf::CommissionAndFeesReport>(
            core::kInCommissionAndFees, [this](const protobuf::CommissionAndFeesReport &msg) {
                executions_.updateAll([&](Executions &result) {
                    const bool mine = std::ranges::any_of(result.details, [&](const auto &d) {
                        return d.execution().execid() == msg.execid();
                    });
                    if (mine) {
                        result.commissions.push_back(msg);
                    }
                });
                notify([&](OrderObserver &o) { o.onCommission(msg); });
            });
    }

    // ---- placing ------------------------------------------------------------------

    core::Result<void> OrderService::sendOrder(const int orderId, const protobuf::Contract &contract,
                                               protobuf::Order order) const {
        // Defaults of the IBKR client that protobuf does not have.
        if (!order.has_transmit()) {
            order.set_transmit(true);
        }
        if (!order.has_exemptcode()) {
            order.set_exemptcode(-1);
        }
        protobuf::PlaceOrderRequest message;
        message.set_orderid(orderId);
        *message.mutable_contract() = contract;
        *message.mutable_order() = std::move(order);
        if (!sender_.send(core::kOutPlaceOrder, message)) {
            return std::unexpected(core::notSent());
        }
        return {};
    }

    core::Result<void> OrderService::place(const int orderId, const protobuf::Contract &contract,
                                           const protobuf::Order &order) const {
        if (order.whatif()) {
            return invalid("Use preview() for a what-if order");
        }
        if (previews_.contains(orderId)) {
            return invalid(kPreviewPending);
        }
        return sendOrder(orderId, contract, order);
    }

    core::Result<void> OrderService::modify(const int orderId, const protobuf::Contract &contract,
                                            const protobuf::Order &order) const {
        if (order.whatif()) {
            return invalid("Use preview() for a what-if order");
        }
        if (previews_.contains(orderId)) {
            return invalid(kPreviewPending);
        }
        return sendOrder(orderId, contract, order);
    }

    core::Result<void> OrderService::cancel(const int orderId, const protobuf::OrderCancel &details) const {
        protobuf::CancelOrderRequest message;
        message.set_orderid(orderId);
        *message.mutable_ordercancel() = details;
        if (!sender_.send(core::kOutCancelOrder, message)) {
            return std::unexpected(core::notSent());
        }
        return {};
    }

    core::Result<void> OrderService::cancelAll() const {
        if (!sender_.send(core::kOutGlobalCancel, protobuf::GlobalCancelRequest{})) {
            return std::unexpected(core::notSent());
        }
        return {};
    }

    core::Result<void> OrderService::bindManualOrders(const bool enabled) const {
        protobuf::AutoOpenOrdersRequest message;
        message.set_autobind(enabled);
        if (!sender_.send(core::kOutAutoOpenOrders, message)) {
            return std::unexpected(core::notSent());
        }
        return {};
    }

    core::Result<void> OrderService::exerciseOptions(const int orderId, const protobuf::Contract &option,
                                                     const ExerciseAction action, const int quantity,
                                                     const std::string &account, const bool overrideDefault) const {
        if (quantity <= 0) {
            return invalid("Quantity must be positive");
        }
        if (previews_.contains(orderId)) {
            return invalid(kPreviewPending);
        }
        protobuf::ExerciseOptionsRequest message;
        message.set_orderid(orderId);
        *message.mutable_contract() = option;
        message.set_exerciseaction(static_cast<int>(action));
        message.set_exercisequantity(quantity);
        message.set_account(account);
        message.set_override(overrideDefault);
        if (!sender_.send(core::kOutExerciseOptions, message)) {
            return std::unexpected(core::notSent());
        }
        return {};
    }

    // ---- queries ------------------------------------------------------------------
    // Entries are registered before sending, so a fast reply cannot be missed.

    core::Sent<protobuf::OpenOrder> OrderService::sendPreview(const int orderId, const protobuf::Contract &contract,
                                                              protobuf::Order order) {
        if (sender_.serverVersion() == 0) {
            return rejected<protobuf::OpenOrder>("Not connected");
        }
        order.set_whatif(true);
        order.set_transmit(true); // a what-if is never executed
        auto [future, added] = previews_.add(orderId);
        if (!added) {
            return rejected<protobuf::OpenOrder>(kPreviewPending);
        }
        if (const auto sent = sendOrder(orderId, contract, std::move(order)); !sent) {
            previews_.fail(orderId, sent.error());
        }
        return {.key = orderId, .future = future};
    }

    core::Sent<OpenOrders> OrderService::sendOpenOrders(const OpenOrdersScope scope) {
        std::lock_guard lock(queryMutex_);
        auto [future, added] = openOrders_.add(kKey);
        if (!added && scope != openOrdersScope_) {
            return rejected<OpenOrders>("An open orders request with another scope is in flight");
        }
        if (added) {
            openOrdersScope_ = scope;
            const bool sent = scope == OpenOrdersScope::ThisClient
                                  ? sender_.send(core::kOutOpenOrders, protobuf::OpenOrdersRequest{})
                                  : sender_.send(core::kOutAllOpenOrders, protobuf::AllOpenOrdersRequest{});
            if (!sent) {
                openOrders_.fail(kKey, core::notSent());
            }
        }
        return {.key = kKey, .future = future};
    }

    core::Sent<CompletedOrders> OrderService::sendCompletedOrders(const bool apiOnly) {
        std::lock_guard lock(queryMutex_);
        auto [future, added] = completedOrders_.add(kKey);
        if (!added && apiOnly != completedApiOnly_) {
            return rejected<CompletedOrders>("A completed orders request with another filter is in flight");
        }
        if (added) {
            completedApiOnly_ = apiOnly;
            protobuf::CompletedOrdersRequest message;
            message.set_apionly(apiOnly);
            if (!sender_.send(core::kOutCompletedOrders, message)) {
                completedOrders_.fail(kKey, core::notSent());
            }
        }
        return {.key = kKey, .future = future};
    }

    core::Sent<Executions> OrderService::sendExecutions(const protobuf::ExecutionFilter &filter) {
        const int reqId = ids_.next();
        auto [future, added] = executions_.add(reqId);
        protobuf::ExecutionRequest message;
        message.set_reqid(reqId);
        *message.mutable_executionfilter() = filter;
        if (!sender_.send(core::kOutExecutions, message)) {
            executions_.fail(reqId, core::notSent());
        }
        return {.key = reqId, .future = future};
    }

    template<typename T>
    core::Result<T> OrderService::await(core::PendingRequests<T> &pending, const core::Sent<T> &sent,
                                        const std::chrono::milliseconds timeout) {
        core::expire(pending, sent, timeout); // TWS has no cancel for these
        return sent.future.get();
    }

    OrderService::Future<protobuf::OpenOrder> OrderService::requestPreview(const int orderId,
                                                                           const protobuf::Contract &contract,
                                                                           const protobuf::Order &order) {
        return sendPreview(orderId, contract, order).future;
    }

    core::Result<protobuf::OpenOrder> OrderService::preview(const int orderId, const protobuf::Contract &contract,
                                                            const protobuf::Order &order,
                                                            const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(previews_, sendPreview(orderId, contract, order), timeout);
    }

    OrderService::Future<OpenOrders> OrderService::requestOpenOrders(const OpenOrdersScope scope) {
        return sendOpenOrders(scope).future;
    }

    core::Result<OpenOrders> OrderService::openOrders(const OpenOrdersScope scope,
                                                      const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(openOrders_, sendOpenOrders(scope), timeout);
    }

    OrderService::Future<CompletedOrders> OrderService::requestCompletedOrders(const bool apiOnly) {
        return sendCompletedOrders(apiOnly).future;
    }

    core::Result<CompletedOrders> OrderService::completedOrders(const bool apiOnly,
                                                                const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(completedOrders_, sendCompletedOrders(apiOnly), timeout);
    }

    OrderService::Future<Executions> OrderService::requestExecutions(const protobuf::ExecutionFilter &filter) {
        return sendExecutions(filter).future;
    }

    core::Result<Executions> OrderService::executions(const protobuf::ExecutionFilter &filter,
                                                      const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return core::calledFromCallback();
        }
        return await(executions_, sendExecutions(filter), timeout);
    }

    // ---- errors and disconnects ---------------------------------------------------

    bool OrderService::onRequestError(const protobuf::ErrorMessage &error) {
        return executions_.fail(error.id(), {.code = error.errorcode(), .message = error.errormsg()});
    }

    bool OrderService::onOrderMessage(const protobuf::ErrorMessage &message) {
        if (previews_.contains(message.id())) {
            if (core::classifyMessage(message) != core::MessageSeverity::Error) {
                return false;
            }
            return previews_.fail(message.id(), {.code = message.errorcode(), .message = message.errormsg()});
        }
        notify([&](OrderObserver &o) { o.onMessage(message); });
        return false;
    }

    void OrderService::onDisconnected() {
        const auto error = core::disconnected();
        previews_.failAll(error);
        openOrders_.failAll(error);
        completedOrders_.failAll(error);
        executions_.failAll(error);
        notify([](OrderObserver &o) { o.onDisconnected(); });
    }
}
