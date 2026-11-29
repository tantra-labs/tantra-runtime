# 0044 — Cash-flow backtest follow-ups: rotation strategy, named baskets, venue fees, same-instant pricing, Python hook parity

**Status**: open
**Target Scope**: `tantra-runtime-strategy`, `tantra-runtime-api-rest` (`executor.rs`, `registry.rs`), `tantra-runtime-backtest` (`engine.rs`); Python parity in `tantra-ffi` / `tantra-strategies`
**Plan**: [`0014`](../plans/0014-unified-portfolio-valuation-cashflow-backtest-and-mcp-dossier-hub.md) Phase C (follows closed gap 0042; root gap [`0032`](../../../docs/gaps/0032-missing-cashflow-sip-simulation-and-options-capital-suitability.md))

## What's missing

Gap 0042 landed scheduled contributions (`BacktestEngine::with_cashflow_schedule`, `BacktestRequest.cashflow_schedule`), XIRR/TWRR, comma-separated universes and the equal-weight, buy-only `sip_rebalancer`. Left out on purpose:

1. **Core + swing rotation.** UC3 (design 0007) wants a fixed core sleeve that receives each contribution plus a swing sleeve that rotates on a momentum/indicator signal. Only the equal-weight core exists; registered strategies take no parameters on `/backtests`, so target weights and sleeve rules can't be passed in yet.
2. **Named baskets.** A universe is an explicit `SYMBOL.EXCHANGE` list; it can't name an index or ETF basket resolved from the `tantra-data` classifications (`ClassificationsProjectionReader`).
3. **Venue fees.** The engine still charges the kokoro `TaxBreakdown` model, not `tantra_core::FeeSchedulePort` (`tantra-market` `IndiaFeeSchedule`); overlaps gap [0037](0037-backtest-qty-truncation-and-venue-fees.md).
4. **Same-instant pricing.** When several instruments share a bar timestamp, `sip_rebalancer` orders every instrument on the first bar of that instant, and the engine fills an instrument whose bar hasn't been replayed yet at its previous close. Harmless for daily SIP runs; wrong for intraday rotation.
5. **Python parity.** `Strategy::on_cashflow` has no counterpart in the Python `tantra.strategies.base.Strategy` (owned by `tantra-strategies` / exposed via `tantra-ffi`), so Python strategies can't react to contributions.

## Why

Scope control for plan 0014 Phase C: the engine, wire and a minimal SIP strategy first.

## How to close it

1. Add strategy parameters to registered strategies on `/backtests` (or compile them from the strategy catalog) and implement a `core_swing_rotation` strategy (target core weights, swing sleeve signal, rebalance band).
2. Resolve `universe` names like `index:NIFTY50` through the classifications reader at submit time.
3. Route engine charges through `FeeSchedulePort` together with gap 0037.
4. Give the engine a per-instant batch (all bars of one timestamp) before strategy dispatch, or have the rebalancer defer until every instrument's bar for the instant has arrived.
5. Add `on_cashflow` to the Python `Strategy` base and the FFI runner (file the gap in the owning repo when picked up).
