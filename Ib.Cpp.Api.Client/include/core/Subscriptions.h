#pragma once

#include <memory>
#include <mutex>
#include <ranges>
#include <unordered_map>
#include <utility>
#include <vector>

namespace core {
    // Thread-safe map of request id to observer. Observers are called outside the lock.
    template<typename TObserver>
    class Subscriptions {
    public:
        void add(const int id, std::shared_ptr<TObserver> observer) {
            std::lock_guard lock(mutex_);
            observers_.emplace(id, std::move(observer));
        }

        std::shared_ptr<TObserver> find(const int id) {
            std::lock_guard lock(mutex_);
            const auto it = observers_.find(id);
            return it == observers_.end() ? nullptr : it->second;
        }

        // Removes and returns the observer, null if there was none.
        std::shared_ptr<TObserver> take(const int id) {
            std::lock_guard lock(mutex_);
            const auto node = observers_.extract(id);
            return node ? node.mapped() : nullptr;
        }

        std::vector<std::shared_ptr<TObserver> > takeAll() {
            std::lock_guard lock(mutex_);
            std::vector<std::shared_ptr<TObserver> > all;
            for (auto &observer: observers_ | std::views::values) {
                all.push_back(std::move(observer));
            }
            observers_.clear();
            return all;
        }

    private:
        std::mutex mutex_;
        std::unordered_map<int, std::shared_ptr<TObserver> > observers_;
    };
}
