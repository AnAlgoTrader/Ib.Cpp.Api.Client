#include "marketdata/Quote.h"

namespace marketdata {
    namespace {
        // Tick type ids, see TickType in the IBKR reference (EWrapper.h).
        enum Tick {
            BidSize = 0, Bid = 1, Ask = 2, AskSize = 3, Last = 4, LastSize = 5, High = 6, Low = 7, Volume = 8,
            Close = 9, Open = 14,
            DelayedBid = 66, DelayedAsk = 67, DelayedLast = 68, DelayedBidSize = 69, DelayedAskSize = 70,
            DelayedLastSize = 71, DelayedHigh = 72, DelayedLow = 73, DelayedVolume = 74, DelayedClose = 75,
            DelayedOpen = 76
        };

        bool isDelayed(const int tickType) {
            return tickType >= DelayedBid && tickType <= DelayedOpen;
        }
    }

    bool Quote::apply(const protobuf::TickPrice &tick) {
        std::optional<double> *price;
        std::string *size = nullptr;
        switch (tick.ticktype()) {
            case Bid: case DelayedBid: price = &bid; size = &bidSize; break;
            case Ask: case DelayedAsk: price = &ask; size = &askSize; break;
            case Last: case DelayedLast: price = &last; size = &lastSize; break;
            case High: case DelayedHigh: price = &high; break;
            case Low: case DelayedLow: price = &low; break;
            case Close: case DelayedClose: price = &close; break;
            case Open: case DelayedOpen: price = &open; break;
            default: return false;
        }
        // -1 with nothing behind it means "no data". Combos can have real negative prices.
        if (tick.price() == -1 && (tick.size().empty() || tick.size() == "0")) {
            price->reset();
        } else {
            *price = tick.price();
        }
        if (size != nullptr && !tick.size().empty()) {
            *size = tick.size();
        }
        delayed = delayed || isDelayed(tick.ticktype());
        return true;
    }

    bool Quote::apply(const protobuf::TickSize &tick) {
        std::string *size;
        switch (tick.ticktype()) {
            case BidSize: case DelayedBidSize: size = &bidSize; break;
            case AskSize: case DelayedAskSize: size = &askSize; break;
            case LastSize: case DelayedLastSize: size = &lastSize; break;
            case Volume: case DelayedVolume: size = &volume; break;
            default: return false;
        }
        *size = tick.size();
        delayed = delayed || isDelayed(tick.ticktype());
        return true;
    }
}
