#include "core/ObserverRegistry.h"
#include <algorithm>

namespace core {
    void ObserverRegistry::add(observers::ObserverPtr observer) {
        if (!observer) {
            return;
        }
        std::lock_guard lock(mutex_);
        if (std::ranges::find(observers_, observer) == observers_.end()) {
            observers_.push_back(std::move(observer));
        }
    }

    void ObserverRegistry::remove(const observers::ObserverPtr &observer) {
        std::lock_guard lock(mutex_);
        std::erase(observers_, observer);
    }

    void ObserverRegistry::clear() {
        std::lock_guard lock(mutex_);
        observers_.clear();
    }
}
