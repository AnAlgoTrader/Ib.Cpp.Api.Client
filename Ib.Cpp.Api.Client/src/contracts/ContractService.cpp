#include "contracts/ContractService.h"

#include "CancelContractData.pb.h"
#include "ContractDataEnd.pb.h"
#include "ContractDataRequest.pb.h"
#include "MarketRule.pb.h"
#include "MarketRuleRequest.pb.h"
#include "MatchingSymbolsRequest.pb.h"
#include "SecDefOptParameterEnd.pb.h"
#include "SecDefOptParamsRequest.pb.h"
#include "SymbolSamples.pb.h"

#include "core/Protocol.h"

namespace contracts {
    namespace {
        core::RequestError notSent() {
            return {.code = core::kErrNotConnected, .message = "Not connected"};
        }

        template<typename T>
        core::Result<T> calledFromCallback() {
            return std::unexpected(core::RequestError{
                .code = core::kErrCalledFromCallback, .message = "Blocking request called from a callback: use requestX()"
            });
        }
    }

    ContractService::ContractService(core::MessageDispatcher &dispatcher, core::IMessageSender &sender,
                                     core::RequestIds &ids)
        : sender_(sender), ids_(ids) {
        registerHandlers(dispatcher);
    }

    void ContractService::registerHandlers(core::MessageDispatcher &dispatcher) {
        const auto onContract = [this](const protobuf::ContractData &msg) {
            details_.update(msg.reqid(), [&](ContractList &list) { list.push_back(msg); });
        };
        dispatcher.on<protobuf::ContractData>(core::kInContractData, onContract);
        dispatcher.on<protobuf::ContractData>(core::kInBondContractData, onContract);
        dispatcher.on<protobuf::ContractDataEnd>(core::kInContractDataEnd, [this](const protobuf::ContractDataEnd &msg) {
            details_.complete(msg.reqid());
        });

        dispatcher.on<protobuf::SymbolSamples>(core::kInSymbolSamples, [this](const protobuf::SymbolSamples &msg) {
            symbols_.update(msg.reqid(), [&](SymbolMatches &matches) {
                matches.assign(msg.contractdescriptions().begin(), msg.contractdescriptions().end());
            });
            symbols_.complete(msg.reqid());
        });

        dispatcher.on<protobuf::SecDefOptParameter>(
            core::kInSecDefOptParameter, [this](const protobuf::SecDefOptParameter &msg) {
                optionParameters_.update(msg.reqid(), [&](OptionParameters &list) { list.push_back(msg); });
            });
        dispatcher.on<protobuf::SecDefOptParameterEnd>(
            core::kInSecDefOptParameterEnd, [this](const protobuf::SecDefOptParameterEnd &msg) {
                optionParameters_.complete(msg.reqid());
            });

        dispatcher.on<protobuf::MarketRule>(core::kInMarketRule, [this](const protobuf::MarketRule &msg) {
            marketRules_.update(msg.marketruleid(), [&](PriceIncrements &increments) {
                increments.assign(msg.priceincrements().begin(), msg.priceincrements().end());
            });
            marketRules_.complete(msg.marketruleid());
        });
    }

    // ---- sending ----------------------------------------------------------------
    // The entry is registered before sending, so a fast reply cannot be missed.

    ContractService::Request<ContractList> ContractService::sendDetails(const protobuf::Contract &contract) {
        const int reqId = ids_.next();
        auto [future, added] = details_.add(reqId);

        protobuf::ContractDataRequest request;
        request.set_reqid(reqId);
        *request.mutable_contract() = contract;
        if (!sender_.send(core::kOutContractData, request)) {
            details_.fail(reqId, notSent());
        }
        return {.key = reqId, .future = future};
    }

    ContractService::Request<SymbolMatches> ContractService::sendMatchingSymbols(const std::string &pattern) {
        const int reqId = ids_.next();
        auto [future, added] = symbols_.add(reqId);

        protobuf::MatchingSymbolsRequest request;
        request.set_reqid(reqId);
        request.set_pattern(pattern);
        if (!sender_.send(core::kOutMatchingSymbols, request)) {
            symbols_.fail(reqId, notSent());
        }
        return {.key = reqId, .future = future};
    }

    ContractService::Request<OptionParameters> ContractService::sendOptionParameters(
        const std::string &symbol, const std::string &secType, const int conId, const std::string &futFopExchange) {
        const int reqId = ids_.next();
        auto [future, added] = optionParameters_.add(reqId);

        protobuf::SecDefOptParamsRequest request;
        request.set_reqid(reqId);
        request.set_underlyingsymbol(symbol);
        request.set_underlyingsectype(secType);
        request.set_underlyingconid(conId);
        if (!futFopExchange.empty()) {
            request.set_futfopexchange(futFopExchange);
        }
        if (!sender_.send(core::kOutSecDefOptParams, request)) {
            optionParameters_.fail(reqId, notSent());
        }
        return {.key = reqId, .future = future};
    }

    ContractService::Request<PriceIncrements> ContractService::sendMarketRule(const int marketRuleId) {
        auto [future, added] = marketRules_.add(marketRuleId);
        if (added) {
            protobuf::MarketRuleRequest request;
            request.set_marketruleid(marketRuleId);
            if (!sender_.send(core::kOutMarketRule, request)) {
                marketRules_.fail(marketRuleId, notSent());
            }
        }
        return {.key = marketRuleId, .future = future};
    }

    template<typename T>
    bool ContractService::expire(core::PendingRequests<T> &pending, const Request<T> &request,
                                 const std::chrono::milliseconds timeout) {
        if (request.future.wait_for(timeout) == std::future_status::ready) {
            return false;
        }
        // If the reply lands between these two lines, fail() does nothing and the reply wins.
        return pending.fail(request.key, {core::kErrTimeout, "Request timed out"});
    }

    template<typename T>
    core::Result<T> ContractService::await(core::PendingRequests<T> &pending, const Request<T> &request,
                                           const std::chrono::milliseconds timeout) {
        expire(pending, request, timeout);
        return request.future.get();
    }

    // ---- public API -------------------------------------------------------------

    ContractService::Future<ContractList> ContractService::requestDetails(const protobuf::Contract &contract) {
        return sendDetails(contract).future;
    }

    core::Result<ContractList> ContractService::details(const protobuf::Contract &contract,
                                                        const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return calledFromCallback<ContractList>();
        }
        const auto request = sendDetails(contract);
        if (expire(details_, request, timeout) && sender_.serverVersion() >= core::kMinCancelContractDataServerVer) {
            protobuf::CancelContractData cancel;
            cancel.set_reqid(request.key);
            sender_.send(core::kOutCancelContractData, cancel);
        }
        return request.future.get();
    }

    ContractService::Future<SymbolMatches> ContractService::requestMatchingSymbols(const std::string &pattern) {
        return sendMatchingSymbols(pattern).future;
    }

    core::Result<SymbolMatches> ContractService::matchingSymbols(const std::string &pattern,
                                                                 const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return calledFromCallback<SymbolMatches>();
        }
        return await(symbols_, sendMatchingSymbols(pattern), timeout);
    }

    ContractService::Future<OptionParameters> ContractService::requestOptionParameters(
        const std::string &underlyingSymbol, const std::string &underlyingSecType, const int underlyingConId,
        const std::string &futFopExchange) {
        return sendOptionParameters(underlyingSymbol, underlyingSecType, underlyingConId, futFopExchange).future;
    }

    core::Result<OptionParameters> ContractService::optionParameters(
        const std::string &underlyingSymbol, const std::string &underlyingSecType, const int underlyingConId,
        const std::string &futFopExchange, const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return calledFromCallback<OptionParameters>();
        }
        return await(optionParameters_,
                     sendOptionParameters(underlyingSymbol, underlyingSecType, underlyingConId, futFopExchange),
                     timeout);
    }

    ContractService::Future<PriceIncrements> ContractService::requestMarketRule(const int marketRuleId) {
        return sendMarketRule(marketRuleId).future;
    }

    core::Result<PriceIncrements> ContractService::marketRule(const int marketRuleId,
                                                              const std::chrono::milliseconds timeout) {
        if (sender_.onReaderThread()) {
            return calledFromCallback<PriceIncrements>();
        }
        return await(marketRules_, sendMarketRule(marketRuleId), timeout);
    }

    // ---- errors and disconnects ---------------------------------------------------

    bool ContractService::onRequestError(const protobuf::ErrorMessage &error) {
        const core::RequestError requestError{.code = error.errorcode(), .message = error.errormsg()};
        return details_.fail(error.id(), requestError) ||
               symbols_.fail(error.id(), requestError) ||
               optionParameters_.fail(error.id(), requestError);
    }

    void ContractService::onDisconnected() {
        const core::RequestError error{.code = core::kErrNotConnected, .message = "Disconnected before the reply"};
        details_.failAll(error);
        symbols_.failAll(error);
        optionParameters_.failAll(error);
        marketRules_.failAll(error);
    }
}
