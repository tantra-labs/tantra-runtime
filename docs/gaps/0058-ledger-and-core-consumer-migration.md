# 0058 — Runtime has not fully migrated to the new ledger/core provider APIs

**Status**: partially closed (a, b, c, e 2026-12-09; most of d 2026-12-21); open items below (2026-12-08 filed).
**Area**: `runtime-actors`, `runtime-backtest`, `runtime-api-rest` · **Severity**: medium
**Plan**: root plan 0026 (Wave 1 follow-up) · **Providers**: `tantra-ledger` 0016/0018/0021/0022, `tantra-core` 0006/0009

## Done

- (a) `oms_restore.rs` builds entries with `OrderEntry::restore(OrderEntryParts { .. })`; an inconsistent row is a `CorruptOrder` error.
- (b) `ExecutionActor` matches `FillOutcome::LateFill` explicitly (persisted, reported as `FillLate`).
- (c) `crates/tantra-runtime-engine/src/backtest/engine.rs` and `crates/tantra-runtime-engine/src/actors/portfolio.rs` build `Transaction::try_new`.
- (e) `RuntimeNseCalendar` removed; `NseTradingCalendar` implements both `tantra_core::TradingCalendar` (using `sessions_for_date`) and `tantra_market_compute::MarketCalendar`, wired directly in `experimental_analysis.rs` and `strategy_loop.rs`.
- (d, main part, 2026-12-21, `7a9cd9d`, `a6949b2`, `a4e6f09`) Bounded journals and day-end rollover:
  - `PortfolioActor` posts each fill to a capped `DoubleEntryLedger` under `{client_order_id}:{fill_id}` before the position book changes, so a refused fill (duplicate, cap) changes nothing. Holdings are kept at cost basis; realized PnL goes to income.
  - `day_end_archives` (migration 017) + `DayEndArchiveStore`; `PortfolioMsg::RolloverJournal` and `ExecutionMsg::ArchiveTerminalOrders` persist first and drop from memory only after the save. A full journal rolls over by itself when a store is attached. Archived fill ids stay known for up to two journal capacities.
  - `DayEndRolloverJob` (00:05 IST, terminal orders kept 24 h) drives both; `LiveExecution` starts it (gap 0053). With the event log (gap 0036) the journal archive and its marker are one transaction, so only orders can be archived twice. After a lost commit reply, entries can be archived twice: readers de-duplicate by transaction id / client order id.
  - Per-caller performance journals are capped (`JOURNAL_LIMITS`); a full journal answers 409 `journal_capacity_exceeded`.
- (d, trade journal, 2026-12-21, plan 0016: `56f7661`, `c9eeb9f`, `5f9dd54` and the route commit between them) `/trade-journal/*` is on when a database is configured, stored in it (migration 019) and filled from every caller's closed paper lots, net of both fills' fees.
- (d, fee entries, 2026-12-21) Each fill's reported fee is taken from journal cash and booked to its expense accounts, or whole to `Expenses:FeesUnitemized` when no matching breakdown is given. A fee in another currency is logged and left out; it never refuses the fill. The actor's own fee estimate is gone.

## What's stubbed or hardcoded

- (d) remainder:
  - Demerger: no runtime code adjusts lots, so `adjust_lot_for_demerger_with_policy` has no caller. Needs `tantra-ledger` 0021 / `tantra-core` 0017 and a price source for `CashInLieu`.
  - Trade journal, what is left after plan 0016: `GET /trade-journal/compare?accountA&accountB` compares the caller's whole history with itself (`ClosedTrade` has no journal account); open paper lots are memory-only, so a position opened before a restart never closes into the journal; `SharedLedger` does not model paper short sales, so they produce no closed trades.
  - `PortfolioActor` books every holding as Delivery. Fees are journaled as the fill reports them, but every live broker adapter in `tantra-exec` (`zerodha`, `angelone`, `upstox`, `core::reconcile`) reports zero, so live journals show none until an adapter supplies them. The actor's `cash` figure follows neither notionals nor fees; the journal's cash account does.
  - An opening fill at price zero (free allotment) has no legs to post and is refused; it needs a corporate-action path.
  - The Postgres side of migrations 017 and 019 (`DayEndArchiveStore`, `SqlxTradeJournalStore`) has not been run against a real server.
- (f) `market_feed::wire::Bar` (legacy f64 type from `tantra-market-store`) in runtime-api-rest `screener.rs`, engine `runtime/catalog.rs`, `bar_pump.rs`, `market.rs`, `state.rs` and `tests/chat_projection_tests.rs`.

## How to close it

2. (d) Close the remainder items above, each with its provider.
3. (f) Move to `tantra_core::Bar` (core 0009 remaining #2). Related runtime 0024 covers only `bar_pump` f64.

## Verify

`make prod`; targeted `-p tantra-runtime-persistence`, `-p tantra-runtime-engine`, `-p tantra-runtime-engine` and one api-rest test binary at a time (never `make -C tantra-runtime test`).

## Dependencies

`tantra-ledger` 0018, 0021 (demerger remainder needs `tantra-core` 0017), 0022; `tantra-core` 0009. Related: runtime 0024.
