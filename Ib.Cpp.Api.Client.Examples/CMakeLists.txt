cmake_minimum_required(VERSION 3.20)

project(Ib.Cpp.Api.Client.Examples LANGUAGES CXX)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# The library is consumed the way any external project would: fetch it from GitHub, then
# link to Ib.Cpp.Api.Client::client. To build against a local checkout instead, configure
# with -DFETCHCONTENT_SOURCE_DIR_IB_CLIENT=<path to the repository root>.
include(FetchContent)
FetchContent_Declare(ib_client
        GIT_REPOSITORY https://github.com/AnAlgoTrader/Ib.Cpp.Api.Client.git
        GIT_TAG v1050.02
        GIT_SHALLOW TRUE
        SOURCE_SUBDIR Ib.Cpp.Api.Client
)
FetchContent_MakeAvailable(ib_client)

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
