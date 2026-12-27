#pragma once

#include <exception>
#include <iostream>

namespace core {
    // Runs a user callback. An exception must not escape into the reader thread.
    template<typename Func>
    void safeCall(Func &&func) {
        try {
            func();
        } catch (const std::exception &e) {
            std::cerr << "[ib_client] observer threw: " << e.what() << std::endl;
        } catch (...) {
            std::cerr << "[ib_client] observer threw an unknown exception" << std::endl;
        }
    }
}
