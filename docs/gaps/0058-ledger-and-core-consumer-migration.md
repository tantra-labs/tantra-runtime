# 0058 — Runtime has not fully migrated to the new ledger/core provider APIs

**Status**: partially closed 2026-12-09 (items a, b, c-backtest); open items below (2026-12-08 filed).
**Area**: `runtime-actors`, `runtime-backtest`, `runtime-api-rest` · **Severity**: medium
**Plan**: root plan 0026 (Wave 1 follow-up) · **Providers**: `tantra-ledger` 0016/0018/0021/0022, `tantra-core` 0006/0009

## Done

- (a) `oms_restore.rs` builds entries with `OrderEntry::restore(OrderEntryParts { .. })`; an inconsistent row is a `CorruptOrder` error.
- (b) `ExecutionActor` matches `FillOutcome::LateFill` explicitly (persisted, reported as `FillLate`).
- (c, backtest) `tantra-runtime-backtest/src/engine.rs` builds `Transaction::try_new`.

## What's stubbed or hardcoded

Ledger can privatise `OrderEntry` fields now; `Transaction` fields wait on (c).

- (c) `crates/tantra-runtime-actors/src/portfolio.rs` (~265) still builds a `Transaction` literal (file is in flight under gap 0036).
- (d) No use of `JournalStore::with_limits` (`trade_journal.rs` ~375 uses `JournalStore::new()`), `DoubleEntryLedger::with_max_transactions`, archive hooks (`archive_closed_trades_before`, `archive_notes_before`), day-end `OrderStateMachine::archive_terminal`, or `adjust_lot_for_demerger_with_policy`.
- (e) `RuntimeNseCalendar` now implements core `TradingCalendar` by delegation (fixes the workspace build against `MarketCalendar: TradingCalendar`); the wrapper itself (it only adds `session()`) remains, in `tantra-runtime-api-rest/src/experimental_analysis.rs` (~65, 1100, 1615, 2052, 2265) and `strategy_loop.rs`.
- (f) `market_feed::wire::Bar` (legacy f64 type from `tantra-market-store`) in runtime-api-rest `screener.rs`, `catalog.rs`, `bar_pump.rs`, `market.rs`, `state.rs` and `tests/chat_projection_tests.rs`.

## How to close it

1. (c) `Transaction::try_new` / `try_from_money_legs`, post through `DoubleEntryLedger::post` (ledger 0018).
2. (d) Configure `with_limits` / `with_max_transactions`; call the archive hooks from a day-end task with ledger rollover via snapshot (ledger 0022); demerger via `adjust_lot_for_demerger_with_policy` with price `CashInLieu` (ledger 0021).
3. (e) Replace shims with core `TradingCalendar` (core 0006 consumer step 3; core impls forward for `Arc`/`&`/`Box`).
4. (f) Move to `tantra_core::Bar` (core 0009 remaining #2). Related runtime 0024 covers only `bar_pump` f64.

## Verify

`make prod`; targeted `-p tantra-runtime-persistence`, `-p tantra-runtime-actors`, `-p tantra-runtime-backtest` and one api-rest test binary at a time (never `make -C tantra-runtime test`).

## Dependencies

`tantra-ledger` 0018, 0021 (demerger remainder needs `tantra-core` 0017), 0022; `tantra-core` 0006, 0009. Related: runtime 0024.
