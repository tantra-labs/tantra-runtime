# 0042 — `tantra-runtime-backtest` lacks scheduled periodic cash inflows (`CashFlowSchedule`) and `XIRR` reporting

**Status**: open
**Target Scope**: `tantra-runtime-backtest`, `tantra-runtime-api` (`runs.rs`)
**Plan**: [`0014`](../plans/0014-unified-portfolio-valuation-cashflow-backtest-and-mcp-dossier-hub.md) (root [`0024`](../../../docs/plans/0024-autonomous-portfolio-aware-verifiable-research-platform.md), root gap [`0032`](../../../docs/gaps/0032-missing-cashflow-sip-simulation-and-options-capital-suitability.md))

## What's missing

`BacktestRequest` and `BacktestEngine` (`crates/tantra-runtime-backtest/src/engine.rs`) support only a single upfront `initial_capital` deposit on a single symbol or closed-book manifest. They cannot:
1. Inject scheduled periodic savings (`CashFlowSchedule`, e.g., `₹10,000/month × 24 months` rolled to open IST sessions via `NseTradingCalendar`) through `PaperExchange::deposit_cash`.
2. Track uninvested carry-forward cash across discrete whole-share monthly rebalances + swing sleeve rotations.
3. Report both money-weighted `XIRR` (`MWRR`) and time-weighted `TWRR` alongside total contributed capital and cumulative statutory friction in `BacktestResult`.

## Why

Backtest unification (`plan 0005`) targeted single-account `initial_cash` trading strategies before recurring savings (`UC3`) was introduced.

## How to close it

1. Add `cashflow_schedule: Option<CashFlowSchedule>` and multi-instrument universe support to `BacktestRequest` / `BacktestEngine`.
2. On each session matching `schedule.expand_dates(&calendar)`, credit `PaperExchange::deposit_cash`, invoke the strategy/rebalancer `on_cashflow` hook, apply `FeeSchedulePort` charges (coordinating with `gap 0037` venue fee cleanup), and record dated external cash flows for `tantra_ledger_performance::xirr`.
3. Add deterministic golden cash-flow backtest tests in `crates/tantra-runtime-backtest/tests/cashflow_sip_tests.rs`.
