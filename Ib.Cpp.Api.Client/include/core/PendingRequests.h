#pragma once

#include <future>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "core/Request.h"

namespace core {
    // Correlates replies with requests. Each entry collects a value over one or more
    // messages and is finished exactly once, by complete(), fail() or failAll().
    template<typename T>
    class PendingRequests {
    public:
        using Future = std::shared_future<Result<T> >;

        // The bool is false if the key was already pending: the caller shares that
        // request and must not send it again.
        std::pair<Future, bool> add(const int key) {
            std::lock_guard lock(mutex_);
            const auto [it, inserted] = entries_.try_emplace(key);
            if (inserted) {
                it->second.future = it->second.promise.get_future().share();
            }
            return {it->second.future, inserted};
        }

        [[nodiscard]] bool contains(const int key) const {
            std::lock_guard lock(mutex_);
            return entries_.contains(key);
        }

        template<typename Func>
        void update(const int key, Func &&func) {
            std::lock_guard lock(mutex_);
            if (const auto it = entries_.find(key); it != entries_.end()) {
                func(it->second.value);
            }
        }

        // Applies func to every pending value.
        template<typename Func>
        void updateAll(Func &&func) {
            std::lock_guard lock(mutex_);
            for (auto &[key, entry]: entries_) {
                func(entry.value);
            }
        }

        bool complete(const int key) {
            std::lock_guard lock(mutex_);
            const auto node = entries_.extract(key);
            if (!node) {
                return false;
            }
            node.mapped().promise.set_value(std::move(node.mapped().value));
            return true;
        }

        bool fail(const int key, RequestError error) {
            std::lock_guard lock(mutex_);
            const auto node = entries_.extract(key);
            if (!node) {
                return false;
            }
            node.mapped().promise.set_value(std::unexpected(std::move(error)));
            return true;
        }

        void failAll(const RequestError &error) {
            std::lock_guard lock(mutex_);
            for (auto &[key, entry]: entries_) {
                entry.promise.set_value(std::unexpected(error));
            }
            entries_.clear();
        }

    private:
        struct Entry {
            T value{};
            std::promise<Result<T> > promise;
            Future future;
        };

        mutable std::mutex mutex_;
        std::unordered_map<int, Entry> entries_;
    };
}
