#pragma once

#include <chrono>
#include <string>
#include <vector>

#include "ContractData.pb.h"
#include "ContractDescription.pb.h"
#include "PriceIncrement.pb.h"
#include "SecDefOptParameter.pb.h"

#include "core/IMessageSender.h"
#include "core/MessageDispatcher.h"
#include "core/PendingRequests.h"

namespace contracts {
    using ContractList = std::vector<protobuf::ContractData>;
    using SymbolMatches = std::vector<protobuf::ContractDescription>;
    using OptionParameters = std::vector<protobuf::SecDefOptParameter>;
    using PriceIncrements = std::vector<protobuf::PriceIncrement>;

    // Contract reference data. Thread-safe.
    //
    // Each query has two forms:
    //  - requestX() returns a future at once, so many can be in flight. It finishes on a
    //    reply, a TWS error or a disconnect. Never wait on it from a callback.
    //  - x() blocks with a timeout. From a callback it fails at once instead of deadlocking.
    class ContractService : public core::IRequestOwner {
    public:
        static constexpr std::chrono::milliseconds kDefaultTimeout{10000};

        template<typename T>
        using Future = typename core::PendingRequests<T>::Future;

        ContractService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender, core::RequestIds &ids);

        // Every contract matching the description. A vague one can return thousands.
        Future<ContractList> requestDetails(const protobuf::Contract &contract);

        core::Result<ContractList> details(const protobuf::Contract &contract,
                                           std::chrono::milliseconds timeout = kDefaultTimeout);

        // By start of ticker or company name.
        Future<SymbolMatches> requestMatchingSymbols(const std::string &pattern);

        core::Result<SymbolMatches> matchingSymbols(const std::string &pattern,
                                                    std::chrono::milliseconds timeout = kDefaultTimeout);

        // Expirations and strikes per exchange. Leave futFopExchange empty for stock options.
        Future<OptionParameters> requestOptionParameters(const std::string &underlyingSymbol,
                                                         const std::string &underlyingSecType,
                                                         int underlyingConId,
                                                         const std::string &futFopExchange = {});

        core::Result<OptionParameters> optionParameters(const std::string &underlyingSymbol,
                                                        const std::string &underlyingSecType,
                                                        int underlyingConId,
                                                        const std::string &futFopExchange = {},
                                                        std::chrono::milliseconds timeout = kDefaultTimeout);

        // Price increments for a rule id from ContractDetails.marketRuleIds.
        Future<PriceIncrements> requestMarketRule(int marketRuleId);

        core::Result<PriceIncrements> marketRule(int marketRuleId,
                                                 std::chrono::milliseconds timeout = kDefaultTimeout);

        bool onRequestError(const protobuf::ErrorMessage &error) override;

        void onDisconnected() override;

    private:
        template<typename T>
        struct Request {
            int key;
            Future<T> future;
        };

        Request<ContractList> sendDetails(const protobuf::Contract &contract);

        Request<SymbolMatches> sendMatchingSymbols(const std::string &pattern);

        Request<OptionParameters> sendOptionParameters(const std::string &symbol, const std::string &secType,
                                                       int conId, const std::string &futFopExchange);

        Request<PriceIncrements> sendMarketRule(int marketRuleId);

        // Returns true if the request timed out here.
        template<typename T>
        bool expire(core::PendingRequests<T> &pending, const Request<T> &request, std::chrono::milliseconds timeout);

        template<typename T>
        core::Result<T> await(core::PendingRequests<T> &pending, const Request<T> &request,
                              std::chrono::milliseconds timeout);

        void registerHandlers(core::MessageDispatcher &dispatcher);

        core::IMessageSender &sender_;
        core::RequestIds &ids_;

        core::PendingRequests<ContractList> details_;
        core::PendingRequests<SymbolMatches> symbols_;
        core::PendingRequests<OptionParameters> optionParameters_;
        core::PendingRequests<PriceIncrements> marketRules_; // keyed by rule id, not request id
    };
}
