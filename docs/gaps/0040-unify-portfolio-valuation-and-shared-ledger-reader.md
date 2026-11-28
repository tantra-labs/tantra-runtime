# 0040 — `/portfolio` returns `501`, `portfolio_store.rs` uses `f64`/sync `std::fs`, and `LedgerPortfolioReader` ignores user holdings

**Status**: open — partially closed: item 1 (`501`) and the `leverage: f64` half of item 2 fixed by plan 0014 slice A1 (`portfolio_valuation::value_document` + `PortfolioSummaryResponse`); SQLx persistence (item 2) and the `PortfolioReader` wiring (item 3) remain.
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
