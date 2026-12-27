#pragma once

#include "AccountSummary.pb.h"
#include "AccountUpdateMulti.pb.h"
#include "AccountUpdateTime.pb.h"
#include "AccountValue.pb.h"
#include "PnL.pb.h"
#include "PnLSingle.pb.h"
#include "PortfolioValue.pb.h"
#include "Position.pb.h"
#include "PositionMulti.pb.h"
#include "core/Request.h"

// Called on the reader thread; keep it short.
// onEnd() marks the end of the initial data. onError() means the subscription is over.
namespace account {
    class SummaryObserver {
    public:
        virtual ~SummaryObserver() = default;
        virtual void onValue(const protobuf::AccountSummary &) {}
        virtual void onEnd() {}
        virtual void onError(const core::RequestError &) {}
    };

    class PortfolioObserver {
    public:
        virtual ~PortfolioObserver() = default;
        virtual void onValue(const protobuf::AccountValue &) {}
        virtual void onPosition(const protobuf::PortfolioValue &) {}
        virtual void onUpdateTime(const protobuf::AccountUpdateTime &) {}
        virtual void onEnd() {}
        virtual void onError(const core::RequestError &) {}
    };

    class PositionObserver {
    public:
        virtual ~PositionObserver() = default;
        virtual void onPosition(const protobuf::Position &) {}
        virtual void onEnd() {}
        virtual void onError(const core::RequestError &) {}
    };

    class AccountPositionObserver {
    public:
        virtual ~AccountPositionObserver() = default;
        virtual void onPosition(const protobuf::PositionMulti &) {}
        virtual void onEnd() {}
        virtual void onError(const core::RequestError &) {}
    };

    class AccountValueObserver {
    public:
        virtual ~AccountValueObserver() = default;
        virtual void onValue(const protobuf::AccountUpdateMulti &) {}
        virtual void onEnd() {}
        virtual void onError(const core::RequestError &) {}
    };

    // In the PnL messages TWS sends DBL_MAX for a figure it does not have.
    class PnLObserver {
    public:
        virtual ~PnLObserver() = default;
        virtual void onPnL(const protobuf::PnL &) {}
        virtual void onError(const core::RequestError &) {}
    };

    class PositionPnLObserver {
    public:
        virtual ~PositionPnLObserver() = default;
        virtual void onPnL(const protobuf::PnLSingle &) {}
        virtual void onError(const core::RequestError &) {}
    };
}
