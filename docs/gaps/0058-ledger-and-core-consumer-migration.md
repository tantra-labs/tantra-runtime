# 0058 — Runtime has not fully migrated to the new ledger/core provider APIs

**Status**: partially closed 2026-12-09 (items a, b, c, e); open items below (2026-12-08 filed).
**Area**: `runtime-actors`, `runtime-backtest`, `runtime-api-rest` · **Severity**: medium
**Plan**: root plan 0026 (Wave 1 follow-up) · **Providers**: `tantra-ledger` 0016/0018/0021/0022, `tantra-core` 0006/0009

## Done

- (a) `oms_restore.rs` builds entries with `OrderEntry::restore(OrderEntryParts { .. })`; an inconsistent row is a `CorruptOrder` error.
- (b) `ExecutionActor` matches `FillOutcome::LateFill` explicitly (persisted, reported as `FillLate`).
- (c) `crates/tantra-runtime-engine/src/backtest/engine.rs` and `crates/tantra-runtime-engine/src/actors/portfolio.rs` build `Transaction::try_new` (the actors one validates the principal holdings/cash legs only; fee legs are future ledger-integration work, not a migration item).
- (e) `RuntimeNseCalendar` removed; `NseTradingCalendar` implements both `tantra_core::TradingCalendar` (using `sessions_for_date`) and `tantra_market_compute::MarketCalendar`, wired directly in `experimental_analysis.rs` and `strategy_loop.rs`.

## What's stubbed or hardcoded

- (d) No use of `JournalStore::with_limits` (`trade_journal.rs` ~375 uses `JournalStore::new()`), `DoubleEntryLedger::with_max_transactions`, archive hooks (`archive_closed_trades_before`, `archive_notes_before`), day-end `OrderStateMachine::archive_terminal`, or `adjust_lot_for_demerger_with_policy`. `PortfolioActor::record_fill_ledger` builds and validates a principal entry per fill, then drops it: the actor owns no `DoubleEntryLedger`, so live fills leave no journal.
- (f) `market_feed::wire::Bar` (legacy f64 type from `tantra-market-store`) in runtime-api-rest `screener.rs`, engine `runtime/catalog.rs`, `bar_pump.rs`, `market.rs`, `state.rs` and `tests/chat_projection_tests.rs`.

## How to close it

2. (d) Design (2026-12-21):
   - **Portfolio journal**: `PortfolioActor` owns a `DoubleEntryLedger::with_max_transactions`. Each fill is posted under id `{client_order_id}:{fill_id}` before the position book changes, so a refused entry (duplicate, cap) changes nothing. Legs: cash at notional, holdings at cost basis (`notional + pnl` on a buy, `notional - pnl` on a sell), the difference to `Income:RealizedPnL`. Holdings therefore equal signed quantity x entry price, also for shorts and flips. Fee legs stay out (the actor does not charge fees to cash either).
   - **Rollover**: new table `day_end_archives` (migration 017) and `DayEndArchiveStore`. `PortfolioMsg::RolloverJournal` and `ExecutionMsg::ArchiveTerminalOrders` persist first and drop from memory only after the write succeeds; without a store they refuse. A full journal rolls over by itself when a store is attached. Ids of the last archived journal stay known, so a fill replayed after midnight is still a duplicate.
   - **Driver**: `DayEndRolloverJob` (`Job`, 00:05 IST daily) sends both messages; terminal orders are kept 24 h for late fills. Linking it into a binary is gap 0053.
   - **Performance journal**: `JournalStore::with_limits` per caller, capacity errors reported as such. The `archive_closed_trades_before` / `archive_notes_before` hooks are NOT called: this store is memory-only and read directly by the metrics endpoints, so archiving would remove trades from the user's own statistics. Needs a persistent journal store first.
   - **Demerger**: stays open. No runtime code adjusts lots (`PortfolioActor` uses corporate actions for the tax summary only), and it needs ledger 0021 / core 0017 plus a price source for `CashInLieu`.
3. (f) Move to `tantra_core::Bar` (core 0009 remaining #2). Related runtime 0024 covers only `bar_pump` f64.

## Verify

`make prod`; targeted `-p tantra-runtime-persistence`, `-p tantra-runtime-engine`, `-p tantra-runtime-engine` and one api-rest test binary at a time (never `make -C tantra-runtime test`).

## Dependencies

`tantra-ledger` 0018, 0021 (demerger remainder needs `tantra-core` 0017), 0022; `tantra-core` 0009. Related: runtime 0024.
