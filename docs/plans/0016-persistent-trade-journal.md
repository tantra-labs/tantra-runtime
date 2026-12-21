# 0016 — Persistent trade journal, filled from paper trades

**Status**: in progress (2026-12-21). **Closes**: the "Performance journal" item of gap [0058](../gaps/0058-ledger-and-core-consumer-migration.md) (d).
**Scope**: `tantra-runtime-persistence`, `tantra-runtime-api`, `tantra-runtime-engine` (one helper), `tantra-runtime-server`.

## Problem

`/trade-journal/*` answers 503 in every server: nothing attaches a store, the store is memory-only, and closed paper trades never reach it. Three handler bugs hide behind that: a missing `starting_balance` is refused, every balance is recorded as INR, and `PATCH /trade-journal/trades/:id` writes an annotation that no read returns.

## Decisions

1. **The database is the only copy.** Handlers read what they need per request through an async port; there is no in-memory cache to drift. A range holding more than `MAX_JOURNAL_TRADES_PER_QUERY` (100 000) trades is refused (409, narrow the range), never truncated.
2. **On when a database is configured** (`TANTRA_DATABASE_URL`), off (503 `no_journal_store`) otherwise. `AppState::with_journal_store(JournalStore)` stays as the in-memory implementation of the same port.
3. **Source**: `SharedLedger::record_fill`, the one place every caller's paper fills pass through. It reports matched lots to an optional sink after releasing its locks.
4. **The sink never blocks.** `record_fill` runs under the paper exchange's locks, so the sink does `try_send` on a bounded channel (10 000 lots). One writer task saves them in order and retries a failed write with backoff. A full queue drops the lot, logs an error and counts it. Shutdown closes the queue and drains it within a timeout.
5. **Trade ids are minted by the sink**, not taken from the lot: paper fill ids (`F000001`) restart with the process, and one lot can close in several parts. Format `pt-{exit time, UTC, microseconds}-{boot id}-{sequence}`: unique across restarts, and id order is time order, which streak and drawdown metrics need within a day.
6. **Fees**: a closed trade carries its share of both the entry and the exit fill's fee. Shares are by quantity; the last part takes the remainder, so the shares add up to the fee charged.
7. **Exit date** is the IST date, as holding days are.

## Interfaces

`tantra-runtime-persistence::trade_journal`: `TradeJournalRepository` (async trait), `TradeJournalError`, `AnnotationPatch`, `SqlxTradeJournalStore`; migration `019_trade_journal` (`trade_journal_accounts`, `trade_journal_trades`, `trade_journal_notes`, all keyed by owner first).

`tantra-runtime-api::shared_ledger`: `ClosedLotSink` trait, `SharedLedger::with_closed_lot_sink`; `ClosedLotEntry` gains `opened_at` and `fees`.

`tantra-runtime-engine::exec::paper_exchange`: `owner_of_shared_account(&AccountId) -> Option<&str>`, the inverse of `shared_account_id_for`.

`tantra-runtime-server::trade_journal_writer`: the sink and its writer task.

## Phases

- [x] A. Port, SQL store, migration 019.
- [x] B. Fees, open time and sink in `SharedLedger`; account-to-owner helper.
- [x] C. Handlers on the port; fixes for `starting_balance`, currency, annotations, trade cursor; unknown trade id is 404.
- [ ] D. Writer task, bootstrap wiring, shutdown drain, end-to-end test across a restart.

## Not covered (stays in gap 0058)

- `GET /trade-journal/compare?accountA&accountB` compares a caller's whole history with itself: `ClosedTrade` has no journal account.
- Open paper lots do not survive a restart, so a position opened before one never closes into the journal.
- Paper short sales are not modelled by `SharedLedger`, so they produce no closed trades.

## Verify

`cargo fmt --check`; clippy (`--profile prod -D warnings`); targeted tests of the touched crates, one server test binary at a time; `make prod`.
