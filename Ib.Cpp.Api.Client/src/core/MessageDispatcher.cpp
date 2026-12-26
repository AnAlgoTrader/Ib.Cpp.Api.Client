#include "core/MessageDispatcher.h"

namespace core {
    DispatchResult MessageDispatcher::dispatch(const int baseMsgId, const std::string_view payload) const {
        const auto it = handlers_.find(baseMsgId);
        if (it == handlers_.end()) {
            return DispatchResult::UnknownId;
        }
        return it->second(payload) ? DispatchResult::Handled : DispatchResult::ParseError;
    }
}
