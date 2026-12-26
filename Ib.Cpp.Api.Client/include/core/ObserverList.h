#pragma once

#include <algorithm>
#include <exception>
#include <iostream>
#include <memory>
#include <mutex>
#include <vector>

namespace core {
    // Thread-safe, typed, copy-on-write observer list. notify() only copies a shared_ptr
    // under the lock (no allocation, no dynamic_cast) and calls observers outside it, so
    // callbacks may add or remove observers. A removed observer can still receive the
    // notification that is already in progress.
    template<typename TObserver>
    class ObserverList {
    public:
        void add(std::shared_ptr<TObserver> observer) {
            if (!observer) {
                return;
            }
            std::lock_guard lock(mutex_);
            if (std::ranges::find(*list_, observer) != list_->end()) {
                return;
            }
            auto next = std::make_shared<List>(*list_);
            next->push_back(std::move(observer));
            list_ = std::move(next);
        }

        void remove(const std::shared_ptr<TObserver> &observer) {
            std::lock_guard lock(mutex_);
            auto next = std::make_shared<List>(*list_);
            std::erase(*next, observer);
            list_ = std::move(next);
        }

        // An exception from one observer is logged and does not stop the others.
        template<typename Func>
        void notify(Func &&func) const {
            std::shared_ptr<const List> snapshot;
            {
                std::lock_guard lock(mutex_);
                snapshot = list_;
            }
            for (const auto &observer: *snapshot) {
                try {
                    func(*observer);
                } catch (const std::exception &e) {
                    std::cerr << "[ib_client] observer threw: " << e.what() << std::endl;
                } catch (...) {
                    std::cerr << "[ib_client] observer threw an unknown exception" << std::endl;
                }
            }
        }

    private:
        using List = std::vector<std::shared_ptr<TObserver> >;

        mutable std::mutex mutex_;
        std::shared_ptr<const List> list_ = std::make_shared<const List>();
    };
}
