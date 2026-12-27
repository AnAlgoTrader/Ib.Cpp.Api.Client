#pragma once

#include <optional>
#include <string>

#include "TickPrice.pb.h"
#include "TickSize.pb.h"

namespace marketdata {
    // The latest of the common ticks. A field stays empty until TWS sends it.
    // apply() can also be used from a QuoteObserver to keep a live quote.
    struct Quote {
        std::optional<double> bid, ask, last, open, high, low, close;
        std::string bidSize, askSize, lastSize, volume;
        bool delayed = false; // at least one value is delayed data

        void apply(const protobuf::TickPrice &tick);

        void apply(const protobuf::TickSize &tick);
    };
}
