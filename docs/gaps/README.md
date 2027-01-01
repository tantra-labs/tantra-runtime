# Gaps Index — `tantra-runtime`

Per workspace rule `.agents/rules/gap-tracking.md`:
- Gaps are individual features (`docs/gaps/XXXX-*.md`).
- Plans are collections of gaps (`docs/plans/XXXX-*.md`).
- When implemented, gap documents are cleaned up from `docs/gaps/` and recorded in this index.

## Open Gaps

| # | Title | Target Scope | Status |
|---|---|---|---|
| [0075](0075-per-caller-rest-algo-id-and-body-caps.md) | Per-caller/strategy SEBI `AlgoId` (retire global `REST_ALGO_ID`) and cap `dispatch.rs` body reads | `tantra-runtime-server` | Open (2026-12-26); root plan 0027 §4 |
| [0076](0076-livermore-pivotal-loop-and-pyramid-backtest.md) | Livermore pivotal loop, favorable-only pyramid tranches & sector-breadth wiring | `tantra-runtime-api`, `tantra-runtime-engine`, `tantra-runtime-server` | Open (2026-12-28); root plan 0034 (`0027` §4) |
| [0077](0077-ephemeral-portfolio-strategy-builder-and-diagnostics.md) | Ephemeral portfolios, declarative Strategy Builder eval/sweep, bulk technicals snapshot & diagnostic attribution | `tantra-runtime-api`, `tantra-runtime-engine`, `tantra-runtime-server` | Open (2026-12-28); root plan 0035 (`0027` §4) |
| [0078](0078-default-portfolio-tax-and-fee-reports.md) | `/reports/tax` and `/reports/fees` use fixed fee ratios, loose buy/sell pairing and only the default portfolio | `tantra-runtime-server` | Open (2026-12-30); root plan 0036 |
| [0079](0079-openapi-v2-anyvalue-null-methods-and-wire-version-drift.md) | 89/130 `AnyValue` OpenAPI v2 operations, `null` `PathItem` verbs, `wire::API_VERSION = "v1"`, forked `Order`/`InstrumentKind`, and `SYMBOL.EXCHANGE` path drift | `tantra-runtime-api`, `tantra-runtime-server` | Open (2026-12-30); plan `0020`, root plan `0037` |
| [0080](0080-complete-trading-gtt-super-margin-funds-and-postback-routes.md) | Missing `/api/v2` routes for order modify/smart/cancel-all/split, GTT/Forever, Super Orders, multi-leg options, margin calculators, funds, position conversion, kill switch, and broker postbacks | `tantra-runtime-api`, `tantra-runtime-engine`, `tantra-runtime-server` | Open (2026-12-30); plan `0020`, root plan `0037` |
| [0081](0081-mode-aware-multiplexed-stream-and-3state-session-health.md) | `/api/v2/stream` hard-wired to `paper_accounts`, missing `bars`/`greeks`/`trading_state`/`modify_order` frames, and 3-state broker `SessionHealth` | `tantra-runtime-server`, `tantra-runtime-api` | Open (2026-12-30); plan `0020`, root plan `0037` |
| [0082](0082-hot-lakehouse-reload-freshness-daemon-and-writable-universes.md) | Startup-frozen Lakehouse & universes, missing `DataFreshnessDaemon`, un-provenanced stale rebalance marks, and read-only `/api/v2/universes` | `tantra-runtime-api`, `tantra-runtime-engine`, `tantra-runtime-server` | Open (2027-01-01); root plan `0038` |
| [0083](0083-research-extension-worker-dip-proposals-vault-and-portfolio-import.md) | Missing supervised Python `ResearchWorker` (`/api/v2/extensions`), dip-deployment rebalance/alert pipeline, broker vault routes, and `/portfolios/{id}/import` | `tantra-runtime-api`, `tantra-runtime-engine`, `tantra-runtime-server` | Open (2027-01-01); root plan `0038` |
| [0074](0074-live-readiness-and-stream-drain.md) | Readiness has no broker-session, feed-lag or actor check; open SSE streams hold the SIGTERM drain; no OTLP exporter | `tantra-runtime-server`, `tantra-runtime-engine` | Partially closed 2026-12-27 (items 1 & 2 done; `server.telemetry` config/validation/warning wired; `opentelemetry-otlp` crate export awaits `Cargo.lock` addition) |
| [0067](0067-bars-download-yfinance-stopgap.md) | On-demand bars download runs yfinance in a subprocess | `tantra-runtime-server` (`market.rs`, `state.rs`); provider `tantra-data` plan 0013 | Open (2026-12-24) |
| [0064](0064-daily-loss-limit-across-replicas.md) | Daily-loss and order-to-trade limits are counted per replica; limit halts do not reach other replicas; replicas overwrite one risk snapshot row | `tantra-runtime-server` (`risk_persistence.rs`), `tantra-runtime-persistence`, provider `tantra-risk` | Open (2026-12-22) |
| [0055](0055-live-order-gateway-for-python-strategies.md) | Live order gateway: REST backing for cancel / open orders / positions / `GET /orders/events` drain done (`9573aea`); `tantra-strategies` gateway impl, live-broker backing (0053) and persisted events remain | `tantra-runtime-server`, consumer `tantra-strategies` gap 0009, `tantra-ffi` | Partial (2026-12-20), medium; root gap 0013 |
| [0054](0054-risk-reference-verification.md) | Risk reference-data loader (0039) never verified against real NSE data; freeze-wins test, F&O dynamic band and daily ingest owed | `tantra-runtime-server` (`risk_reference`), provider `tantra-data` | Open (2026-12-03), medium, verification; manual checklist for the human in the doc (2026-12-20); root gap 0013 |
| [0053](0053-live-execution-composition-root.md) | Live execution composition root: `LiveExecution`, `PreparedServer::with_live_execution`, opt-in `server.live` config + `TANTRA_{BROKER}_{FIELD}` wiring, and startup holdings refusal + periodic holdings comparison are done and tested; operator credentials/accounts/opening cash (Dhan) and watched live trial remain | `tantra-runtime-server`, operator binary | Partially closed 2026-12-27 (items 1 & 2 done) |

## Closed Gaps

Closed and merged gaps are not listed here. Their records (closing commits, follow-ups) live in git history: `git log -p -- docs/gaps/README.md`. Numbers used so far, never reused: 0001, 0002, 0003, 0004, 0005, 0006, 0007, 0008, 0009, 0010, 0011, 0012, 0013, 0014, 0015, 0016, 0017, 0018, 0019, 0020, 0021, 0022, 0023, 0024, 0025, 0026, 0027, 0028, 0029, 0030, 0031, 0032, 0033, 0034, 0035, 0036, 0037, 0038, 0039, 0040, 0041, 0042, 0043, 0044, 0046, 0047, 0048, 0049, 0050, 0051, 0052, 0056, 0057, 0058, 0059, 0060, 0061, 0062, 0063, 0065, 0066, 0068, 0069, 0070, 0071, 0072, 0073.
