#pragma once

#include <vector>

#include "HistoricalDataBar.pb.h"
#include "core/Request.h"

namespace history {
    struct BarSeries {
        std::vector<protobuf::HistoricalDataBar> bars;
        std::string startDateTime;
        std::string endDateTime;
    };

    // A keep-up-to-date bar subscription. Called on the reader thread; keep it short.
    class BarObserver {
    public:
        virtual ~BarObserver() = default;

        // Once, with the bars up to now.
        virtual void onHistory(const BarSeries &) {
        }

        // The forming bar changed, or a new one started (compare bar.date()).
        virtual void onBarUpdate(const protobuf::HistoricalDataBar &) {
        }

        // The subscription is over: TWS rejected it or the connection closed.
        virtual void onError(const core::RequestError &) {
        }
    };
}
