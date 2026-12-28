# Ib.Cpp.Api.Client (library)
# API Version = 1050.02

The rewritten IBKR client library. It builds a static library target named `ib_client` with alias `Ib.Cpp.Api.Client::client`.

## Layout

- `include/` – public headers. `IbClient.h` is the main entry point; the rest is grouped by domain (`core`, `session`, `contracts`, `marketdata`, `history`, `news`, `account`, `orders`, `scanner`, `observers`).
- `src/` – implementations, mirroring the include domains.
- `tests/` – tests run against an in-process fake TWS (`FakeTws.h`), no real TWS/account/network required.

## Core concepts

- **`IbClient`** wires the connection, dispatcher, and services together.
- **`core/`** contains transport, framing, message dispatch, request/subscription primitives, and shared error/threading helpers.
- **Domain services** expose the API. Most request-style operations come in two forms:
  - `requestX(...)` returns a future/handle immediately.
  - `x(...)` blocks with a timeout (and must not be called from a callback).
- **Observers** receive pushed events (connection/session messages, order updates, market data ticks). Callbacks run on the reader thread.

## Build / test

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build
```

Tests are enabled when this folder is built as the top-level project (`BUILD_TESTING`).
