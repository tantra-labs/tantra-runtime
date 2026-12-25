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

- (d, product and corporate actions, 2026-12-24, `98144c5`, ledger `0825e33`; core plan 0009 Phase 4) Orders and fills carry `product`; `PortfolioActor` books holdings to `AccountCode::holdings_for_product(fill.product)`. The actor mirrors fills into the FIFO tax-lot book and applies corporate actions (split, bonus, demerger, dividend) to the lots once, when the list is set, on replay and at each `RolloverJournal`; `as_of` is the IST day of the actor's clock (the latest fill's IST day without one). A dividend adds to the account cash and posts `ca:{action_id}:{account}` (cash / `Income:Dividends`). No cash-in-lieu: lots keep exact fractions.

- (d, product on stored fills and product-aware lots, 2026-12-25, root plan 0027 step 15) Migration 027 adds a nullable `fills.product`; a fill stored before it reads as delivery, an unknown token is `Corrupt`. The portfolio actor matches lots by the fill's product (ledger gap 0029) and builds the tax summary from the matched lots over the IST days of the period.

## What's stubbed or hardcoded

- (d) remainder:
  - Trade journal, what is left after plan 0016: `GET /trade-journal/compare?accountA&accountB` compares the caller's whole history with itself (`ClosedTrade` has no journal account); open paper lots are memory-only, so a position opened before a restart never closes into the journal; `SharedLedger` does not model paper short sales, so they produce no closed trades.
  - Fees are journaled as the fill reports them, but every live broker adapter in `tantra-exec` (`zerodha`, `angelone`, `upstox`, `core::reconcile`) reports zero, so live journals show none until an adapter supplies them. The actor's `cash` figure follows neither notionals nor fees; the journal's cash account does.
  - An opening fill at price zero (free allotment) has no legs to post and is refused; it needs a corporate-action path.
  - The Postgres side of migrations 017 and 019 (`DayEndArchiveStore`, `SqlxTradeJournalStore`) has not been run against a real server: gap 0060.

## Decisions (operator, 2026-12-25)

- Open paper lots across a restart: paper fills were never stored one by one (only live fills reach `fills`, which is tied to the `orders` table; settled order-ledger rows keep no prices). Decided 2026-12-25: a bounded async writer saves each paper fill to its own table, and start-up replays them into `SharedLedger` before the journal sink is attached. Lots opened before that cannot be recovered.
- Paper short sales: model them. A sell-to-open opens a short lot, a buy-to-cover closes it into the journal (reuse the signed lots of ledger 0029).
- Trade-journal compare: `ClosedTrade` records the account it was booked to (from the fill), inside the stored trade payload (no migration needed); `compare` filters on it. Trades stored without it read as the caller's paper account.
- Zero-price opening fill (free allotment): a new `tantra_ledger::CorporateAction::Allotment { instrument, quantity, ex_date }`; the portfolio actor opens a zero-cost lot and position and records a corporate-action event with no journal transaction (the gain is taxed at sale). A fill at price zero stays refused, with an error that points to this path.

## How to close it

2. (d) Close the remainder items above, each with its provider.

## Verify

`make prod`; targeted `-p tantra-runtime-persistence`, `-p tantra-runtime-engine`, `-p tantra-runtime-engine` and one api-rest test binary at a time (never `make -C tantra-runtime test`).

## Dependencies

`tantra-ledger` 0018, 0021 (demerger remainder needs `tantra-core` 0017), 0022; `tantra-core` 0009. Related: runtime 0024.
