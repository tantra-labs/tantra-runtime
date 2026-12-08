# 0058 — Runtime has not migrated to the new ledger/core provider APIs

**Status**: open (2026-12-08)
**Area**: `runtime-persistence`, `runtime-actors`, `runtime-backtest`, `runtime-api-rest` · **Severity**: medium
**Plan**: root plan 0026 (Wave 1 follow-up) · **Providers**: `tantra-ledger` 0016/0018/0021/0022, `tantra-core` 0006/0009

## What's stubbed or hardcoded

Providers landed additive APIs; runtime still uses the old shapes (struct literals, f64 bars, local calendar shims).
Ledger will privatise `OrderEntry`/`Transaction` fields once (a) and (c) land.

- (a) `crates/tantra-runtime-persistence/src/oms_restore.rs` (~194) builds an `OrderEntry` literal.
- (b) `crates/tantra-runtime-actors/src/execution.rs` (~181, ~205) does not handle `FillOutcome::LateFill`.
- (c) `tantra-runtime-backtest/src/engine.rs` (~525, ~1405) and `tantra-runtime-actors/src/portfolio.rs` (~258) build `Transaction` literals.
- (d) No use of `JournalStore::with_limits`, `DoubleEntryLedger::with_max_transactions`, archive hooks, day-end `archive_terminal`, or `adjust_lot_for_demerger_with_policy`.
- (e) `RuntimeNseCalendar` shims in `tantra-runtime-api-rest/src/experimental_analysis.rs` (~65, 1092, 1607, 2044, 2257).
- (f) `market_feed::wire::Bar` (legacy f64 type from `tantra-market-store`) in runtime-api-rest `screener.rs`, `catalog.rs`, `bar_pump.rs`, `market.rs`, `state.rs` and `tests/chat_projection_tests.rs`.

## How to close it

1. (a) `OrderEntry::restore(OrderEntryParts { .. })` (ledger 0016 slice D).
2. (b) Match `FillOutcome::LateFill` explicitly (audit + journal, no silent drop) (ledger 0016).
3. (c) `Transaction::try_new` / `try_from_money_legs`, post through `DoubleEntryLedger::post` (ledger 0018).
4. (d) Configure `with_limits` / `with_max_transactions`; call `archive_closed_trades_before`, `archive_notes_before`; day-end `archive_terminal` plus ledger rollover via snapshot (ledger 0022); demerger via `adjust_lot_for_demerger_with_policy` with price `CashInLieu` (ledger 0021).
5. (e) Replace shims with core `TradingCalendar` (core 0006 consumer step 3; core impls forward for `Arc`/`&`/`Box`).
6. (f) Move to `tantra_core::Bar` (core 0009 remaining #2). Related runtime 0024 covers only `bar_pump` f64.

## Verify

`make prod`; targeted `-p tantra-runtime-persistence`, `-p tantra-runtime-actors`, `-p tantra-runtime-backtest` and one api-rest test binary at a time (never `make -C tantra-runtime test`). Then ledger may privatise the fields.

## Dependencies

`tantra-ledger` 0016, 0018, 0021 (demerger remainder needs `tantra-core` 0017), 0022; `tantra-core` 0006, 0009. Related: runtime 0024.
