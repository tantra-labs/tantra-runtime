# 0082 — Startup-frozen Lakehouse & universes, missing `DataFreshnessDaemon`, un-provenanced stale rebalance marks, and read-only `/api/v2/universes`

**Status**: open (2027-01-01)  
**Plan**: root [`0038`](../../../docs/plans/0038-research-workbench-dynamic-ui-and-broker-bridge.md)

## What's stubbed or hardcoded

1. **Startup-frozen Lakehouse & `LiveQuoteStore` fallbacks**: `AppState::from_lakehouse_v3` (`crates/tantra-runtime-server/src/state.rs:1388-1406`) loads `CatalogBars`, `IndexMembershipProjectionReader`, `ClassificationsProjectionReader`, and `LiveQuoteStore` fallback quotes once at process startup and never reloads when `refs/heads/main` advances.
2. **No automated market/index freshness daemon**: `tantra serve` (`bootstrap.rs`) refreshes trading halts and price bands, but runs zero startup or scheduled post-close/intraday bar & index catch-up jobs—leaving catalog bars days behind live sessions unless the user manually runs offline CLIs or per-symbol `POST /bars/download`.
3. **Silent stale marks on `POST /portfolios/{id}/rebalance`**: `post_portfolio_rebalance` (`portfolio.rs:193-210,1040-1105`) prices trades from `LiveQuoteStore` fallback quotes (synthesized from multi-day-old Parquet bars when no live WS feed is attached) without checking session lag or returning `mark_as_of` / `session_lag_days` / `Provenance` on `PortfolioRebalanceResponse` (`rebalance.rs:88-118`).
4. **Read-only `/api/v2/universes`**: `universes.rs:22-116` exposes only `GET /universes` and `GET /universes/{id}`, providing no runtime API to sync `niftyindices.com` Strategy/Broad/Sector/Thematic indices or import custom CSV/URL constituent lists.

## Why

`tantra serve` was originally designed around immutable backtest datasets (`bootstrap.rs:3-4`) before live portfolio rebalancing and interactive strategy-index research were added.

## How to close it

1. Add `LakehouseHotReloader` (`ArcSwap` / `RwLock` snapshot pointer watching `refs/heads/main`) so new Lakehouse v3 bar and reference commits hot-swap atomically into `AppState` and `LiveQuoteStore` without restarting `tantra serve`.
2. Add NSE-calendar-aware `DataFreshnessDaemon` running at startup, post-close (`16:10` / `18:30 IST`), and configurable intraday intervals to invoke `tantra-data` incremental sync (`data 0044`) / connected broker backfill (`0067` retirement) for held portfolio instruments and active universes.
3. Enforce `FreshnessPolicy` (`core 0026`) on `POST /portfolios/{id}/rebalance` and portfolio valuations: include `mark_as_of`, `oldest_mark_as_of`, `session_lag_days`, and `Provenance` in responses, and fail-close with `409 Conflict` (`reason: "stale_market_data"`) when marks lag `last_completed_nse_session` unless `allow_stale_marks` is explicitly requested.
4. Add schema-typed `POST /api/v2/universes/sync` and `POST /api/v2/universes/import` routes (`RouteTable` + `openapi.v2.json` + regenerated clients).
