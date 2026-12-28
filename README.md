# Ib.Cpp.Api.Client

Personal C++23 rewrite of the Interactive Brokers (IBKR) TWS/Gateway API, using the protobuf wire protocol.

This repository is split into three parts:

- `IBKR/` – vendor/reference IBKR C++ API sources kept for comparison (not built by this project).
- `proto/` – IBKR `.proto` schemas used to generate the C++ protobuf bindings.
- `Ib.Cpp.Api.Client/` – the rewritten client library.
- `Ib.Cpp.Api.Client.Examples/` – small executables showing how to use the library.

## How it works

`IbClient` is the entry point. It owns the socket connection, a reader thread, message dispatching, and domain services (session, contracts, market data, history, news, account, orders). Domain operations are exposed through those services (e.g. `client.orders().place(...)`, `client.marketData().snapshot(...)`).

The API is protobuf-first: requests and responses use the generated IBKR protobuf message types.

## Build

Requirements:
- CMake >= 3.20
- A C++23 compiler
- Protobuf (`libprotobuf` + `protoc`)

Build the library:

```bash
cmake -S Ib.Cpp.Api.Client -B build
cmake --build build
```

Build the examples (they fetch the library from GitHub with `FetchContent`; add `-DFETCHCONTENT_SOURCE_DIR_IB_CLIENT="$PWD"` to build against your local checkout):

```bash
cmake -S Ib.Cpp.Api.Client.Examples -B build-examples
cmake --build build-examples
```

## Usage notes

- Connect to TWS or IB Gateway with `ConnectionOptions` (default: `127.0.0.1:4002`, Gateway paper). Make sure API connections are enabled in TWS/Gateway settings.
- `connect()` returns once the session is ready (after `nextValidId`); it returns `std::expected<void, ConnectError>` on failure.
- Order ids are the caller's responsibility: get one with `client.session().nextOrderId()` before each new order and use it before asking again. Asking does not reserve the id. From a callback, call `requestNextOrderId()` and take the id in `ConnectionObserver::onNextValidId`.
- Callbacks/observers run on the reader thread. Keep them short. Do not call blocking service methods from a callback (use the async `requestX()` form instead), and do not destroy the client from a callback.
- `disconnect()` is safe to call from another thread; it waits for the reader thread to finish.
- The library is intended for personal use; it assumes well-formed messages from TWS/Gateway.
