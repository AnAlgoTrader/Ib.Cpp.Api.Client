#pragma once

#include <string>

#include "Contract.pb.h"

// What to ask for. Dates are "yyyymmdd-HH:mm:ss" (UTC) or "yyyymmdd HH:mm:ss TimeZone".
namespace history {
    struct BarsRequest {
        protobuf::Contract contract;
        std::string endDateTime;        // empty = now
        std::string duration = "1 D";   // S, D, W, M or Y
        std::string barSize = "1 hour"; // "1 secs" ... "1 month"
        std::string whatToShow = "TRADES";
        bool useRth = false;            // true = regular trading hours only
        int formatDate = 1;             // 1 = text dates, 2 = epoch seconds
    };

    struct HeadTimestampRequest {
        protobuf::Contract contract;
        std::string whatToShow = "TRADES";
        bool useRth = false;
        int formatDate = 1;
    };

    // Give startDateTime or endDateTime, not both.
    struct TicksRequest {
        protobuf::Contract contract;
        std::string startDateTime;
        std::string endDateTime;
        int numberOfTicks = 1000; // TWS maximum
        bool useRth = false;
        bool ignoreSize = false;  // bid/ask only: skip size-only changes
    };

    struct HistogramRequest {
        protobuf::Contract contract;
        std::string timePeriod = "1 week";
        bool useRth = false;
    };

    // Trading sessions of a contract.
    struct ScheduleRequest {
        protobuf::Contract contract;
        std::string endDateTime; // empty = now
        std::string duration = "1 M";
        bool useRth = false;
    };
}
