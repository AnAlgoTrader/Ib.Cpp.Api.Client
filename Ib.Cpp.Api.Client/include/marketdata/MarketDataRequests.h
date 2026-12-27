#pragma once

#include <string>

#include "Contract.pb.h"

namespace marketdata {
    // Which data quotes use when a live subscription is missing or the market is closed.
    enum class DataType {
        Live = 1,
        Frozen = 2,       // last values at market close
        Delayed = 3,      // 15-20 minutes old, no subscription needed
        DelayedFrozen = 4
    };

    enum class TickByTickType {
        Last,
        AllLast, // also trades such as combos and block trades
        BidAsk,
        Midpoint
    };

    struct DepthRequest {
        protobuf::Contract contract;
        int rows = 5;
        bool smartDepth = false; // aggregate across exchanges (contract.exchange "SMART")
    };
}
