# Ib.Cpp.Api.Client.Examples

Small example programs that consume the library as an external project would (`FetchContent` from GitHub + link to `Ib.Cpp.Api.Client::client`).

## Examples

- `ConnectExample.cpp` – connect/disconnect and basic session events.
- `ContractExample.cpp` – contract/details lookup.
- `MarketDataExample.cpp` – market data type, snapshot, and streaming quotes.
- `HistoryExample.cpp` – historical data requests.
- `NewsExample.cpp` – news requests.
- `AccountExample.cpp` – account/portfolio updates.
- `SessionExample.cpp` – TWS time, accounts, user info, family codes, soft dollar tiers.
- `ScannerExample.cpp` – a one-off market scan.
- `OrderExample.cpp` – order preview and (optionally) place/cancel flow.

## Running

Build:

```bash
cmake -S . -B build
cmake --build build
```

Run an example against TWS or IB Gateway (API connections enabled). Default connection options target `127.0.0.1:4002` (Gateway paper); adjust `ConnectionOptions` in the example if needed.

Be careful with order examples: use a paper account. `OrderExample.cpp` keeps actual placement disabled by default (`place = false`).
