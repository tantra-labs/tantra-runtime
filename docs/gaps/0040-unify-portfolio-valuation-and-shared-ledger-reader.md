# 0040 — `/portfolio` returns `501`, `portfolio_store.rs` uses `f64`/sync `std::fs`, and `LedgerPortfolioReader` ignores user holdings

**Status**: open — partially closed. Slice A1: item 1 (`501`) fixed and `leverage` → `Decimal`. Slice A2: item 2 fixed — `PortfolioRepository` port (`tantra-runtime-persistence::portfolios`) with `SqlxPortfolioStore` (normalized `portfolios`/`portfolio_accounts`/`portfolio_tax_lots`/`portfolio_trades`, used when `TANTRA_DATABASE_URL` is set) and an async `FilePortfolioStore` fallback (no `std::sync::Mutex` on the request path). Slice A3a: multi-portfolio port (`portfolio_id`, `list`, `delete`, 50/caller) + `GET/PUT/DELETE /api/v2/portfolios[/:id[/document]]`; `/portfolio*` serve `default`. Slice A3b: `GET /api/v2/portfolios/:id/risk` + `POST /api/v2/portfolios/:id/impact` (ledger `compute_concentration_snapshot`/`compute_impact_delta` + pure `tantra_risk::evaluate_concentration`), sector classifications loaded at boot, `/reports/concentration` live-marked; shorts weigh by gross exposure and impact on short-held instruments is refused (workaround for `tantra-ledger/docs/gaps/0025-concentration-signed-books.md`). Remaining: item 3 (`PortfolioReader` wiring, A4).
**Target Scope**: `tantra-runtime-api`, `tantra-runtime-api-rest` (`portfolio.rs`, `portfolio_store.rs`, `chat.rs`), `tantra-runtime-persistence`
**Plan**: [`0014`](../plans/0014-unified-portfolio-valuation-cashflow-backtest-and-mcp-dossier-hub.md) (root [`0024`](../../../docs/plans/0024-autonomous-portfolio-aware-verifiable-research-platform.md), root gap [`0030`](../../../docs/gaps/0030-portfolio-state-fragmentation-across-ui-runtime-ledger.md))

## What's stubbed or fragmented

1. ~~`crates/tantra-runtime-api-rest/src/portfolio.rs` returns **`501 not_implemented`** on `GET /portfolio`, `/accounts`, `/positions`, and `/holdings`.~~ Fixed (slice A1): routes value the stored document against live quote mids; unmarked instruments are valued at average price and listed, non-base-currency accounts are excluded from totals (no FX yet).
2. `crates/tantra-runtime-api-rest/src/portfolio_store.rs` ~~contains `pub leverage: f64`~~ (now `Decimal`, slice A1) and synchronous `std::fs` + `std::sync::Mutex` persistence outside SQLx.
3. `LedgerPortfolioReader` (`chat.rs`) reads only OMS `SharedLedger` fills (`"rest-api:<caller>"`), completely blind to user-created/imported investment portfolios currently trapped in `tantra-ui-web`'s `localStorage` (`portfolios-store.ts`).

## Why

Mark-price injection into `tantra_ledger_portfolio::value()` and SQLx persistence for multi-portfolio tax lots were deferred during the initial REST v1/v2 scaffold.

## How to close it

1. Add SQLx tables (`portfolios`, `portfolio_tax_lots`, `portfolio_cash_ledger`) in `tantra-runtime-persistence`, migrating `leverage` to `Decimal` and deleting sync `std::fs` `portfolio_store.rs`.
2. Implement `PortfolioValuationService` joining held tax lots + `SharedLedger` active positions + live/EOD `MarkPricePort` + `Sector` classification, serving `/api/v2/portfolios`, `/api/v2/portfolios/{id}/risk`, and `/api/v2/portfolios/{id}/impact` (`PortfolioImpactDelta`).
3. Back `PortfolioReader` in the unified MCP/ACP tool catalog with `PortfolioValuationService` so both external Claude/Gemini and in-process Copilot audit real holdings before proposing trades.

## Follow-ups noted during slice A2

- **No `portfolio_cash_ledger` table yet**: nothing produces cash-ledger entries; add it with plan 0014 Phase C (`CashFlowSchedule` / `deposit_cash`), not as an empty table.
- **No file → SQL import**: switching a deployment from the file backend to `TANTRA_DATABASE_URL` does not migrate existing `data/portfolios/*.json` documents.
- **Per-caller portfolio cap is soft on Postgres**: two concurrent creates under READ COMMITTED can both pass the `COUNT(*)` check (SQLite serializes writers); add a per-caller advisory lock if the cap must be hard. The file backend counts only parseable files toward the cap.
- **Postgres path compiled, not exercised**: tests run on SQLite in-memory only.
- **Decimals are TEXT on both backends** (exact value + scale round-trip), a deliberate departure from the crate's `DECIMAL(30,16)` convention.
