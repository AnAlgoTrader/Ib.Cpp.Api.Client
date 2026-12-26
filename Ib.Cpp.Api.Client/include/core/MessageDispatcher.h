#pragma once

#include <functional>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace core {
    enum class DispatchResult {
        Handled,
        UnknownId,
        ParseError
    };

    // Maps a base message id to a typed handler. Register all handlers before connecting:
    // the table is read by the reader thread without a lock.
    class MessageDispatcher {
    public:
        template<typename TMessage, typename Func>
        void on(const int baseMsgId, Func func) {
            handlers_[baseMsgId] = [func = std::move(func)](const std::string_view payload) {
                TMessage message;
                if (!message.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
                    return false;
                }
                func(message);
                return true;
            };
        }

        [[nodiscard]] DispatchResult dispatch(int baseMsgId, std::string_view payload) const;

    private:
        std::unordered_map<int, std::function<bool(std::string_view)> > handlers_;
    };
}
