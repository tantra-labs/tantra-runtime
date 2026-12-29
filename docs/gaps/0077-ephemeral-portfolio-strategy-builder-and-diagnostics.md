# Gap 0077 — Ephemeral Portfolios, Declarative Strategy Builder & Diagnostic Attribution

- **Status**: Open (2026-12-28)
- **Plan**: root [`0035`](../../../docs/plans/0035-ai-autonomous-strategy-builder-and-recommendation.md) (`0027` §4)
- **Target Scope**: `tantra-runtime-api`, `tantra-runtime-engine`, `tantra-runtime-server`

## Problem

`tantra-runtime` exposes read-only portfolio access to the agent, single-symbol `StrategyLoopPort` evaluation for 3 hardcoded strategies, and aggregate-only sweep KPIs. To enable AI-driven screening, analysis, parameter tuning, and recommendation without proliferating static strategies, the runtime needs ephemeral portfolio lifecycle, declarative `StrategyBuilderSpec` evaluation/sweeps over watchlists/portfolios, bulk technicals snapshots, and diagnostic trade attribution.

## Required Changes

1. **Ephemeral Portfolio Lifecycle**: Add `Caller`-scoped temporary portfolio creation/deletion (`ephemeral: true`, TTL auto-expiry, `initial_cash`, optional seed watchlist/holdings) and `RuntimePortfolioWritePort`.
2. **Declarative Strategy Builder Endpoint & Multi-Symbol Loop**: Evaluate and sweep `StrategyBuilderSpec` across a `watchlist_id`, `temp_portfolio_id`, or symbol list, returning `OverlayScene` + KPIs + WFE/DSR.
3. **Diagnostic Attribution**: Include compact failure-mode diagnostics on backtest/sweep results (stop-reason breakdown, MFE/MAE summary, regime-split metrics, entry/exit indicator snapshots).
4. **Bulk Technicals Snapshot**: Provide a bounded causal `Decimal` snapshot endpoint/port (`symbols`, `timeframe`, `indicators`, `include_patterns`, `include_regime`).
5. Regenerate `openapi.v2.json` and all 5 client bindings (`scripts/check_openapi_drift.py` green).

## Verification

- `make prod`, `scripts/check_openapi_drift.py`, and targeted integration tests pass.
