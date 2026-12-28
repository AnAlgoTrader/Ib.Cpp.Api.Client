cmake_minimum_required(VERSION 3.20)

project(Ib.Cpp.Api.Client.Examples LANGUAGES CXX)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# The library is consumed the way any external project would: add it, then link to
# Ib.Cpp.Api.Client::client. Point IB_CLIENT_DIR elsewhere if it lives somewhere else.
set(IB_CLIENT_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../Ib.Cpp.Api.Client"
        CACHE PATH "Path to the Ib.Cpp.Api.Client library")
add_subdirectory("${IB_CLIENT_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/Ib.Cpp.Api.Client")

function(add_example name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE Ib.Cpp.Api.Client::client)
endfunction()

add_example(ib_connect_example ConnectExample.cpp)
add_example(ib_contract_example ContractExample.cpp)
add_example(ib_history_example HistoryExample.cpp)
add_example(ib_news_example NewsExample.cpp)
add_example(ib_account_example AccountExample.cpp)
add_example(ib_marketdata_example MarketDataExample.cpp)
add_example(ib_order_example OrderExample.cpp)
add_example(ib_session_example SessionExample.cpp)
add_example(ib_scanner_example ScannerExample.cpp)
