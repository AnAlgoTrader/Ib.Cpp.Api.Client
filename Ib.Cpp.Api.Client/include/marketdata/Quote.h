#pragma once

#include <optional>
#include <string>

#include "TickPrice.pb.h"
#include "TickSize.pb.h"

namespace marketdata {
    // The latest of the common ticks. A field stays empty until TWS sends it.
    struct Quote {
        std::optional<double> bid, ask, last, open, high, low, close;
        std::string bidSize, askSize, lastSize, volume;
        bool delayed = false; // at least one value is delayed data

        // False if the tick is not one of the fields above.
        bool apply(const protobuf::TickPrice &tick);

        bool apply(const protobuf::TickSize &tick);

        bool operator==(const Quote &) const = default;
    };
}
