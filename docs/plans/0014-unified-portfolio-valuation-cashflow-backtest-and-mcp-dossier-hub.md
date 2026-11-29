# Plan 0014: Unified Caller Portfolio SSOT, Authenticated MCP/Dossier Hub & Scheduled Cash-Flow Backtest

**Status**: In progress — Phase A slice A1 landed: `GET /portfolio{,/accounts,/positions,/holdings}` valued via `portfolio_valuation::value_document` (no more `501`), `leverage` → `Decimal`. Slice A2 landed: `PortfolioRepository` port with `SqlxPortfolioStore` (normalized tables) + async `FilePortfolioStore`. Slice A3a landed: multi-portfolio port + `GET/PUT/DELETE /api/v2/portfolios[/:id[/document]]` (create = `PUT` with revision 0; no `POST`). Slice A3b landed: `GET /api/v2/portfolios/{id}/risk`, `POST /api/v2/portfolios/{id}/impact`, boot-loaded sector classifications, live-marked `/reports/concentration` (shorts gross; tantra-ledger gap 0025). Slice A4 landed: chat `PortfolioReader` scoped per session to its caller (`CallerPortfolioReader`, `SessionCallers`; `tantra-agent` `PortfolioReader::scoped`). **Phase A complete; gap 0040 closed** (follow-ups gap 0043). Phase B slice B1 landed: `ResearchDossierRepository` (SQLx + file) and `GET/POST /api/v2/research/dossiers[/{id}]` with server-side receipt checks (unknown run/commit → 422; uncheckable claims downgrade `verified` → `partial_unavailable`). Slice B2 landed: caller-scoped `research` channel on `/api/v2/stream`. Phase C slice C1 landed: `BacktestEngine::with_cashflow_schedule` (SIP credits to every cash book, `Strategy::on_cashflow`, `xirr`/`twrr`/`total_contributed` in `BacktestResult`; `current_equity` counts unsettled cash). Slice C2 landed: `BacktestRequest.cashflow_schedule` + optional `BacktestMetrics.{xirr, twrr, total_contributed}`. Slice C3 landed: comma-separated universes + registered `sip_rebalancer`. **Phase C complete; gap 0042 closed** (follow-ups gap 0044). Next: B3 `/api/v2/mcp` after `tantra-agent` plan 0022.
**Date**: 2026-11-28
**Target Scope**: `tantra-runtime-api`, `tantra-runtime-api-rest`, `tantra-runtime-persistence`, `tantra-runtime-backtest`
**Master Plan**: [`docs/plans/0024-autonomous-portfolio-aware-verifiable-research-platform.md`](../../../docs/plans/0024-autonomous-portfolio-aware-verifiable-research-platform.md) · Design [`docs/design/0007`](../../../docs/design/0007-autonomous-verifiable-portfolio-aware-research-and-ui.md)

## 0. Executive Summary & Objective

Make `tantra-runtime` (`tantra serve`) the **single stateful coordination hub** for both in-process ACP agents and external Claude/Gemini MCP sessions by:
1. Unifying the 3 fragmented portfolio stores into one SQLx-persisted, `Caller`-scoped `PortfolioValuationService` (fixing `501` `/portfolio` routes and `f64`/sync-fs `portfolio_store.rs`).
2. Mounting authenticated `POST/GET /api/v2/mcp` (Streamable-HTTP/SSE), SQLx-persisted `/api/v2/research/dossiers` with server-side `VerificationReceipt` checks, and live `/api/v2/stream` `research_dossier` WS push so external MCP and in-process ACP both hydrate the UI **Research** tab in real time.
3. Extending `tantra-runtime-backtest` to run `CashFlowSchedule` (`₹10,000/mo × 24m`) periodic-deposit & multi-asset swing/core rotation simulations with exact `XIRR` + `TWRR` + `FeeSchedulePort` accounting.

## 1. Context & Gaps Covered

- `docs/gaps/0040` (closed 2026-11-29, Phase A; see the [gaps index](../gaps/README.md)); follow-ups in [`docs/gaps/0043-portfolio-store-and-chat-scoping-follow-ups.md`](../gaps/0043-portfolio-store-and-chat-scoping-follow-ups.md)
- [`docs/gaps/0041-networked-mcp-endpoint-and-live-research-dossier-store.md`](../gaps/0041-networked-mcp-endpoint-and-live-research-dossier-store.md)
- `docs/gaps/0042` (closed 2026-11-29, Phase C; see the [gaps index](../gaps/README.md)); follow-ups in [`docs/gaps/0044-cashflow-backtest-follow-ups.md`](../gaps/0044-cashflow-backtest-follow-ups.md)

## 2. Component Specifications & Phases

### Phase A — Unified `PortfolioValuationService` (`gap 0040`)
1. Replace `portfolio_store.rs` (`leverage: f64`, sync `std::fs`, `std::sync::Mutex`) with SQLx migration `portfolios` + `portfolio_lots` + `portfolio_transactions` in `tantra-runtime-persistence`, keyed by `(caller_id, workspace, portfolio_id)`.
2. Implement `GET/POST/PUT/DELETE /api/v2/portfolios`, `GET /api/v2/portfolios/{id}/risk` (delegating to `tantra-ledger-allocation::concentration` + `tantra-core::quant`), and `POST /api/v2/portfolios/{id}/impact` (evaluating `PortfolioImpactDelta` + `PortfolioConcentrationGate` for candidate trades).
3. Wire `PortfolioReader` (`tantra-agent-chat-tools` / `UnifiedToolCatalog`) to read both held `Portfolio` lots and open OMS `SharedLedger` positions—eliminating `501` in `portfolio.rs`.

### Phase B — Authenticated `/api/v2/mcp` & Live `ResearchDossierStore` (`gap 0041`)
1. Mount `UnifiedToolCatalog` at `POST/GET /api/v2/mcp` behind `auth_middleware` (`Caller` extraction, bounded session map, per-caller rate/compute limits), and update `mcp_stdio_server --runtime-url` to forward stdio JSON-RPC frames with `Authorization: Bearer <token>`.
2. Add SQLx `research_dossiers` store + `GET/POST /api/v2/research/dossiers` + `GET /api/v2/research/dossiers/{id}`. On `publish_research_dossier`, verify `VerificationReceipt` references against `RunStore`, `DataReferenceStore`, and `ManifestResolver`, then broadcast `StreamEvent::ResearchDossierUpdated { dossier_id, use_case, title, updated_at }` on `/api/v2/stream`.

### Phase C — Scheduled Cash-Flow & Multi-Asset Rotation Backtest (`gap 0042`, closed)
1. Extend `BacktestRequest` (`tantra-runtime-api`) and `BacktestEngine` (`tantra-runtime-backtest`) with `cashflow_schedule: Option<CashFlowSchedule>` and basket/rotation support, driving `PaperExchange::deposit_cash` on each IST contribution session, deducting `FeeSchedulePort` charges, tracking carry-forward cash, and emitting both `xirr` (`MWRR`) and `twrr` in `BacktestMetrics`.
