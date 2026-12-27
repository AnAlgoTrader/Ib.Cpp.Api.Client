#pragma once

#include "CommissionAndFeesReport.pb.h"
#include "ErrorMessage.pb.h"
#include "ExecutionDetails.pb.h"
#include "OpenOrder.pb.h"
#include "OrderBound.pb.h"
#include "OrderStatus.pb.h"

namespace orders {
    // Everything TWS pushes about orders. Called on the reader thread; keep it short.
    class OrderObserver {
    public:
        virtual ~OrderObserver() = default;

        virtual void onOpenOrder(const protobuf::OpenOrder &) {}

        // The same status can arrive more than once.
        virtual void onStatus(const protobuf::OrderStatus &) {}

        // Fills, as they happen.
        virtual void onExecution(const protobuf::ExecutionDetails &) {}

        virtual void onCommission(const protobuf::CommissionAndFeesReport &) {}

        // A manual TWS order was given an order id (see bindManualOrders).
        virtual void onBound(const protobuf::OrderBound &) {}

        // Errors and warnings about one order, such as a rejection. id() is the order id.
        // An error does not always mean the order is dead: check its status.
        virtual void onMessage(const protobuf::ErrorMessage &) {}

        // Orders stay working at IBKR. Call openOrders() after reconnecting.
        virtual void onDisconnected() {}
    };
}
