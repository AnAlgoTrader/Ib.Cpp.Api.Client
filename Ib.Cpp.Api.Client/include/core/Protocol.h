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

    // Outgoing message ids.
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
    inline constexpr int kInBondContractData = 18;
    inline constexpr int kInContractDataEnd = 52;
    inline constexpr int kInSecDefOptParameter = 75;
    inline constexpr int kInSecDefOptParameterEnd = 76;
    inline constexpr int kInSymbolSamples = 79;
    inline constexpr int kInMarketRule = 93;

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
