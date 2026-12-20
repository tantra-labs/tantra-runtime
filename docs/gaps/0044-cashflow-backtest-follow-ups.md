# 0044 — Cash-flow backtest follow-ups: rotation strategy, named baskets, venue fees, Python hook parity

**Status**: open
**Target Scope**: `tantra-runtime-engine` (`strategy`), `tantra-runtime-engine` (`runtime/executor.rs`, `runtime/registry.rs`), `tantra-runtime-engine` (`backtest`) (`engine.rs`); Python parity in `tantra-ffi` / `tantra-strategies`
**Plan**: `0014` (implemented; see [plans index](../plans/README.md)) Phase C (follows closed gap 0042; root gap [`0032`](../../../docs/gaps/0032-missing-cashflow-sip-simulation-and-options-capital-suitability.md))

## What's missing

Gap 0042 landed scheduled contributions (`BacktestEngine::with_cashflow_schedule`, `BacktestRequest.cashflow_schedule`), XIRR/TWRR, comma-separated universes and the equal-weight, buy-only `sip_rebalancer`. Left out on purpose (item 4, same-instant pricing, closed 2026-12-20: `SipRebalancer` rebalances on the bar that completes an instant, or on the first bar of the next instant when an instrument has no bar; the engine itself still fills an instrument whose bar has not been replayed at its previous close):

1. **Core + swing rotation.** UC3 (design 0007) wants a fixed core sleeve that receives each contribution plus a swing sleeve that rotates on a momentum/indicator signal. Only the equal-weight core exists; registered strategies take no parameters on `/backtests`, so target weights and sleeve rules can't be passed in yet.
2. **Named baskets.** A universe is an explicit `SYMBOL.EXCHANGE` list; it can't name an index or ETF basket resolved from the `tantra-data` classifications (`ClassificationsProjectionReader`).
3. **Venue fees.** The engine still charges via `tantra_ledger::TaxCalculator`/`TaxBreakdown` (journal postings need its DP-charge split), not `tantra_core::FeeSchedulePort` (`tantra-market` `IndiaFeeSchedule`). Non-India venues now fail closed (gap 0037 closed).
4. **Python parity.** `Strategy::on_cashflow` has no counterpart in the Python `tantra.strategies.base.Strategy` (owned by `tantra-strategies` / exposed via `tantra-ffi`), so Python strategies can't react to contributions.

## Why

Scope control for plan 0014 Phase C: the engine, wire and a minimal SIP strategy first.

## How to close it

1. Add strategy parameters to registered strategies on `/backtests` (or compile them from the strategy catalog) and implement a `core_swing_rotation` strategy (target core weights, swing sleeve signal, rebalance band).
2. Resolve `universe` names like `index:NIFTY50` through the classifications reader at submit time.
3. Route engine charges through `FeeSchedulePort` (keep the journal's DP-charge split).
4. Add `on_cashflow` to the Python `Strategy` base and the FFI runner (file the gap in the owning repo when picked up).
