# व्यापार・运行时 tantra-runtime

> *Central Runtime & Automation: Tokio actor pipeline, event-driven backtester & strategy enhancer (GA/WFO), Axum REST/WS API, cron jobs, and SQLite snapshots.*

Core orchestration engine uniting data feeds, risk gates, strategies, and execution.

## Subcrates (9 crates)

- `tantra-runtime` — Facade re-exporting the member crates (until Plan `0025` Phase 6)
- `tantra-runtime-actors` — Tokio actor engine and message router
- `tantra-runtime-backtest` — Event-driven historical backtester + `enhancer` (GA, Bayesian TPE, WFO, Odysseus)
- `tantra-runtime-strategy` — Strategy lifecycle manager, signal pipeline, and `config` (TOML schema + presets)
- `tantra-runtime-persistence` — SQLite state snapshots & git2 versioned state
- `tantra-runtime-api` — Core RPC/API definitions + opt-in `client` / `client-blocking` HTTP/REST client
- `tantra-runtime-api-rest` — Axum REST & WebSocket server
- `tantra-runtime-jobs` — Cron scheduler & background task worker
- `tantra-runtime-testing` — Mock brokers, feeds, and harness fixtures

## Build & Test

```bash
make prod
make check
make test
```

License: AGPL-3.0.
