# 0042 — `tantra-runtime-backtest` lacks scheduled periodic cash inflows (`CashFlowSchedule`) and `XIRR` reporting

**Status**: open — C1 (engine) landed `5db4e57`, C2 (wire) landed `5b5634c`; C3 (multi-instrument rotation) remains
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

## Phase C decisions (2026-11-29)

Slices, in order:
- **C1 — engine** (`tantra-runtime-strategy`, `tantra-runtime-backtest`): `BacktestEngine::with_cashflow_schedule(schedule)` (errors unless `schedule.initial_capital == config.starting_cash`; `starting_cash` is the initial flow). Each periodic installment is credited on the first event whose IST date (`UTC + 05:30`) is on or after its rolled date, to every cash book at once: `settled_cash`, the account, the strategy context (`LedgerContext::deposit_cash`), and the L2 `PaperExchange::deposit_cash`. A balanced journal entry (`Assets:Cash:BrokerAccount` / `Equity:Contributions`) is posted, and the drawdown peak rises by the deposit so contributions never count as gains. New default-no-op hook `Strategy::on_cashflow(ctx, &CashFlowEvent)`; its intents run with that same event. `BacktestResult` gains `contributions`, `total_contributed`, `unapplied_contributions` (installments dated after the last event), `xirr` and `twrr` (`tantra-ledger-performance`, `None` when undefined). `net_pnl = final_equity - total_contributed`.
- **C2 — wire** (`tantra-runtime-api`, `tantra-runtime-api-rest`): `BacktestRequest.cashflow_schedule`, optional `BacktestMetrics.{xirr, twrr, total_contributed}`, executor wiring + cache key, `total_return` over contributed capital.
- **C3 — multi-instrument universe / rotation**: the executor runs one instrument today (`parse_universe`); basket bars + a core/swing rotation strategy come last.

Not in Phase C: `FeeSchedulePort` in the engine (it keeps the kokoro `TaxBreakdown` cost model; venue fees stay with gap 0037); `on_cashflow` in the Python `tantra.strategies.base.Strategy` (parity follow-up).

C1 landed (`5db4e57`): as decided above, plus a fix to `current_equity`, which now counts unsettled fill cash (it used to show a buy-day spike and settlement-day drop, distorting drawdown, Sharpe and TWRR for every backtest). `total_contributed = initial_cash + credited periodic amounts`, so a run with no events still reports `net_pnl = 0`. A contribution that would overflow the strategy cash, or that the L2 venue refuses, is dropped before any book moves and counted in `unapplied_contributions`. Tests: `cashflow_sip_tests` (6), strategy `cashflow_hook` (4).

C2 landed (`5b5634c`): `BacktestRequest.cashflow_schedule` (validated in `resolve`: INR, `initial_capital` from the schedule or equal to it, `start_date_ist` within `[start, end)` IST, at day granularity) and optional `BacktestMetrics.{xirr, twrr, total_contributed}`; no-schedule runs byte-identical. No registered strategy reinvests contributions yet (the cash idles): a SIP-aware strategy comes with C3. Tests: api `cashflow_resolve` (5), api-rest `rest_backtest_cashflow` (1).

## Slice C3 decisions (2026-11-29)
- **Universe**: a comma-separated `SYMBOL.EXCHANGE` list (1..=50, trimmed, no duplicates). Single-instrument strategies keep refusing a list (`unsupported_universe`); sweeps stay single-instrument.
- **Strategy**: registered `sip_rebalancer` (`tantra-runtime-strategy::SipRebalancer`), equal target weights across the universe, buy-only (no sells, so no STT/capital-gains churn). It invests on the first bar where every instrument has a price, and again after each `on_cashflow`: whole lots (`InstrumentInfo::lot_size`, default 1), largest shortfall to target first, keeping a 1% cash buffer for charges.
- **Executor**: reads bars for every instrument and merges them chronologically (stable in universe order); every instrument must have bars in the range. The cache key's instrument part is the comma-joined list, which equals today's key for one instrument.
- Slices: C3a strategy (strategy crate only), C3b REST wiring.
- Later (not in C3): a core + swing rotation strategy; named baskets resolved from `tantra-data` classifications.
