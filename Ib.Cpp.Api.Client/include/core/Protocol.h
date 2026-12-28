#pragma once

namespace core {
    // v100+ wire protocol constants (see IBKR reference: EClient.h / EDecoder.h).
    inline constexpr char kApiSign[4] = {'A', 'P', 'I', '\0'};
    inline constexpr int kHeaderLen = 4;
    inline constexpr int kRawIntLen = 4;
    inline constexpr int kMaxMsgLen = 0xFFFFFF;
    inline constexpr int kMinClientVer = 100;
    inline constexpr int kMaxClientVer = 226;
    inline constexpr int kProtobufMsgIdOffset = 200;

    // Server version required for protobuf-encoded StartApiRequest / incoming protobuf messages.
    inline constexpr int kMinProtobufServerVer = 213;

    // CancelContractData is newer than the minimum server version.
    inline constexpr int kMinCancelContractDataServerVer = 215;
    inline constexpr int kMinCancelHistoricalTicksServerVer = 215;

    // Outgoing message ids.
    inline constexpr int kOutPlaceOrder = 3;
    inline constexpr int kOutReqIds = 8;
    inline constexpr int kOutSetServerLogLevel = 14;
    inline constexpr int kOutScannerSubscription = 22;
    inline constexpr int kOutCancelScannerSubscription = 23;
    inline constexpr int kOutScannerParameters = 24;
    inline constexpr int kOutManagedAccounts = 17;
    inline constexpr int kOutCurrentTime = 49;
    inline constexpr int kOutSoftDollarTiers = 79;
    inline constexpr int kOutFamilyCodes = 80;
    inline constexpr int kOutUserInfo = 104;
    inline constexpr int kOutCurrentTimeInMillis = 105;
    inline constexpr int kOutCancelOrder = 4;
    inline constexpr int kOutOpenOrders = 5;
    inline constexpr int kOutExecutions = 7;
    inline constexpr int kOutAutoOpenOrders = 15;
    inline constexpr int kOutAllOpenOrders = 16;
    inline constexpr int kOutExerciseOptions = 21;
    inline constexpr int kOutGlobalCancel = 58;
    inline constexpr int kOutCompletedOrders = 99;
    inline constexpr int kOutMarketDepth = 10;
    inline constexpr int kOutCancelMarketDepth = 11;
    inline constexpr int kOutRealTimeBars = 50;
    inline constexpr int kOutCancelRealTimeBars = 51;
    inline constexpr int kOutCalcImpliedVolatility = 54;
    inline constexpr int kOutCalcOptionPrice = 55;
    inline constexpr int kOutCancelCalcImpliedVolatility = 56;
    inline constexpr int kOutCancelCalcOptionPrice = 57;
    inline constexpr int kOutMarketDataType = 59;
    inline constexpr int kOutMarketDepthExchanges = 82;
    inline constexpr int kOutSmartComponents = 83;
    inline constexpr int kOutTickByTick = 97;
    inline constexpr int kOutCancelTickByTick = 98;
    inline constexpr int kOutAccountData = 6;
    inline constexpr int kOutPositions = 61;
    inline constexpr int kOutAccountSummary = 62;
    inline constexpr int kOutCancelAccountSummary = 63;
    inline constexpr int kOutCancelPositions = 64;
    inline constexpr int kOutPositionsMulti = 74;
    inline constexpr int kOutCancelPositionsMulti = 75;
    inline constexpr int kOutAccountUpdatesMulti = 76;
    inline constexpr int kOutCancelAccountUpdatesMulti = 77;
    inline constexpr int kOutPnL = 92;
    inline constexpr int kOutCancelPnL = 93;
    inline constexpr int kOutPnLSingle = 94;
    inline constexpr int kOutCancelPnLSingle = 95;
    inline constexpr int kOutMarketData = 1;
    inline constexpr int kOutCancelMarketData = 2;
    inline constexpr int kOutNewsBulletins = 12;
    inline constexpr int kOutCancelNewsBulletins = 13;
    inline constexpr int kOutNewsArticle = 84;
    inline constexpr int kOutNewsProviders = 85;
    inline constexpr int kOutHistoricalNews = 86;
    inline constexpr int kOutHistoricalData = 20;
    inline constexpr int kOutCancelHistoricalData = 25;
    inline constexpr int kOutHeadTimestamp = 87;
    inline constexpr int kOutHistogramData = 88;
    inline constexpr int kOutCancelHistogramData = 89;
    inline constexpr int kOutCancelHeadTimestamp = 90;
    inline constexpr int kOutHistoricalTicks = 96;
    inline constexpr int kOutCancelHistoricalTicks = 107;
    inline constexpr int kOutContractData = 9;
    inline constexpr int kOutSecDefOptParams = 78;
    inline constexpr int kOutMatchingSymbols = 81;
    inline constexpr int kOutMarketRule = 91;
    inline constexpr int kOutCancelContractData = 106;
    inline constexpr int kOutStartApi = 71;

    // Incoming base message ids (protobuf wire id = base id + kProtobufMsgIdOffset).
    inline constexpr int kInErrorMsg = 4;
    inline constexpr int kInNextValidId = 9;
    inline constexpr int kInContractData = 10;
    inline constexpr int kInManagedAccounts = 15;
    inline constexpr int kInScannerParameters = 19;
    inline constexpr int kInScannerData = 20;
    inline constexpr int kInCurrentTime = 49;
    inline constexpr int kInSoftDollarTiers = 77;
    inline constexpr int kInFamilyCodes = 78;
    inline constexpr int kInUserInfo = 107;
    inline constexpr int kInCurrentTimeInMillis = 109;
    inline constexpr int kInBondContractData = 18;
    inline constexpr int kInContractDataEnd = 52;
    inline constexpr int kInSecDefOptParameter = 75;
    inline constexpr int kInSecDefOptParameterEnd = 76;
    inline constexpr int kInSymbolSamples = 79;
    inline constexpr int kInMarketRule = 93;
    inline constexpr int kInHistoricalData = 17;
    inline constexpr int kInHeadTimestamp = 88;
    inline constexpr int kInHistogramData = 89;
    inline constexpr int kInHistoricalDataUpdate = 90;
    inline constexpr int kInHistoricalTicks = 96;
    inline constexpr int kInHistoricalTicksBidAsk = 97;
    inline constexpr int kInHistoricalTicksLast = 98;
    inline constexpr int kInHistoricalSchedule = 106;
    inline constexpr int kInHistoricalDataEnd = 108;
    inline constexpr int kInNewsBulletin = 14;
    inline constexpr int kInNewsArticle = 83;
    inline constexpr int kInTickNews = 84;
    inline constexpr int kInNewsProviders = 85;
    inline constexpr int kInHistoricalNews = 86;
    inline constexpr int kInHistoricalNewsEnd = 87;
    inline constexpr int kInAccountValue = 6;
    inline constexpr int kInPortfolioValue = 7;
    inline constexpr int kInAccountUpdateTime = 8;
    inline constexpr int kInAccountDataEnd = 54;
    inline constexpr int kInPosition = 61;
    inline constexpr int kInPositionEnd = 62;
    inline constexpr int kInAccountSummary = 63;
    inline constexpr int kInAccountSummaryEnd = 64;
    inline constexpr int kInPositionMulti = 71;
    inline constexpr int kInPositionMultiEnd = 72;
    inline constexpr int kInAccountUpdateMulti = 73;
    inline constexpr int kInAccountUpdateMultiEnd = 74;
    inline constexpr int kInPnL = 94;
    inline constexpr int kInPnLSingle = 95;
    inline constexpr int kInTickPrice = 1;
    inline constexpr int kInTickSize = 2;
    inline constexpr int kInMarketDepth = 12;
    inline constexpr int kInMarketDepthL2 = 13;
    inline constexpr int kInTickOptionComputation = 21;
    inline constexpr int kInTickGeneric = 45;
    inline constexpr int kInTickString = 46;
    inline constexpr int kInRealTimeBar = 50;
    inline constexpr int kInTickSnapshotEnd = 57;
    inline constexpr int kInMarketDataType = 58;
    inline constexpr int kInMarketDepthExchanges = 80;
    inline constexpr int kInTickReqParams = 81;
    inline constexpr int kInSmartComponents = 82;
    inline constexpr int kInRerouteMarketData = 91;
    inline constexpr int kInRerouteMarketDepth = 92;
    inline constexpr int kInTickByTick = 99;
    inline constexpr int kInOrderStatus = 3;
    inline constexpr int kInOpenOrder = 5;
    inline constexpr int kInExecutionDetails = 11;
    inline constexpr int kInOpenOrdersEnd = 53;
    inline constexpr int kInExecutionDetailsEnd = 55;
    inline constexpr int kInCommissionAndFees = 59;
    inline constexpr int kInOrderBound = 100;
    inline constexpr int kInCompletedOrder = 101;
    inline constexpr int kInCompletedOrdersEnd = 102;

    // Local/TWS error codes used when reporting errors as protobuf::ErrorMessage.
    inline constexpr int kErrAlreadyConnected = 501;
    inline constexpr int kErrConnectFail = 502;
    inline constexpr int kErrNotConnected = 504;
    inline constexpr int kErrUnsupportedVersion = 506;
    inline constexpr int kErrBadLength = 507;
    inline constexpr int kErrBadMessage = 508;
    inline constexpr int kErrSocketException = 509;

    // Library-only codes, outside the TWS ranges.
    inline constexpr int kErrTimeout = -2;
    inline constexpr int kErrCalledFromCallback = -3;
    inline constexpr int kErrInvalidArgument = -4;

    inline constexpr int kNoValidId = -1;

    constexpr bool isProtobufMsgId(const int msgId) {
        return msgId > kProtobufMsgIdOffset;
    }

    constexpr int toProtobufMsgId(const int baseMsgId) {
        return baseMsgId + kProtobufMsgIdOffset;
    }

    constexpr int fromProtobufMsgId(const int msgId) {
        return msgId - kProtobufMsgIdOffset;
    }
}
