# 0065 — Durable order state leftovers

**Status**: open (2026-12-22); items 1, 2, 3, 7, 12 and 13 done 2026-12-23 (`dfc5291`, `9dabef8`, `0947140`, `aabd97b`) · **Severity**: low to medium
**Origin**: gap 0021 and plan 0018 (both closed 2026-12-22; root plan 0027 step 4). Known limits found in review.
**Area**: `tantra-runtime-server` (`orders.rs`, `approvals.rs`, `order_persistence.rs`, `trading_state.rs`), `tantra-runtime-engine` (`exec/order_ledger.rs`, `exec/paper_exchange.rs`)

## Done

- 2026-12-23 (`dfc5291`): a failed claim (503) frees the in-memory key (item 3); an approval answered with 503 goes back to pending, a 422 stays consumed (item 7); a failed `trading_state_events` append is a 503 `trading_state_not_replicated` with the change kept on this replica (item 12); tests for two concurrent requests with one key, on one replica and on two (item 13). OpenAPI lists only 200 for these routes, so the new 503 is not in the contract (root plan 0027 step 20).

- 2026-12-23 wave 2 (`9dabef8` engine, `0947140` store, `aabd97b` server; design below): finished rows are folded into settled positions in memory (`fold_terminal_before`) and in the store (`settle`, migration 024 `order_ledger_positions`), so the ledger stops growing and positions survive retention and restarts (items 1, 2). Restore loads every stored row, so an old row no pass has settled yet still counts (review finding). Run: SQLite and PostgreSQL 17 (`order_ledger_tests`, `postgres_tests`, `migrations_tests`), server `retention_tests`, `order_ledger_restore_tests`, `orders_restart_tests`, `approvals_restart_tests`, engine ledger tests; clippy; `make prod`.

## Open items

Wave 3, split: **3a** items 14 and 15 (design below); **3b** items 16 and 4 (the claim path); **3c** items 5, 6, 8–11.

### Wave 3a design (2026-12-23)

- **Cursor paging** (item 14): `terminal_before(cutoff, after: Option<&LedgerCursor>, limit)` returns rows with `(updated_at, ledger_id)` after the cursor; the retention pass moves the cursor to the last row of each page whatever happened to it, so rows it keeps (corrupt order, skipped settle) never stall later rows. It stops on a short page or after `SETTLE_MAX_PAGES`, not on a page that deleted nothing.
- **No quarantine table**: a corrupt row stays in the ledger and is logged and counted (`RetentionReport::ledger_rows_kept`). Restore still refuses to boot on it; that fail-closed signal for the operator stays.
- **Per-row skip in `settle`** (items 14, 15): `settle` returns `SettleOutcome { deleted, skipped }`. A row whose position quantity is corrupt, or whose sum would overflow, is skipped (not deleted, nothing added) with a typed `SettleSkipReason`, and the rest of the batch settles. A placeholder `'0'` position left by a skipped or missed row is deleted.
- **Engine overflow** (item 15): `add_settled` returns `Result<(), SettledOverflow>` (restore fails boot on it); `fold_terminal_before` keeps a row whose fold would overflow; `position`, `positions` and `closable` sum with saturating arithmetic, because they return a plain `Decimal` read by many callers (unreachable with real quantities).

14. **Corrupt rows stall settling.** A row whose order does not parse is kept and returned first by every `terminal_before` page; 500 of them stop the retention pass from reaching later rows. A corrupt position quantity fails every `settle` that touches it. Restore already refuses to boot on either. Page by a `(updated_at, ledger_id)` cursor and quarantine corrupt rows.
15. **Decimal `+` can panic on overflow** in `OrderLedger` (`add_to`, `position`, `positions`) and in `settle`. Not reachable with real quantities; use `checked_add` and a typed error.
16. **A key resent after its row was settled is placed again**: nothing in the store remembers it (true before wave 2 with the blind prune too). Keep a key-only tombstone, or document a 30-day key lifetime in the API.

### Wave 2 design (2026-12-23)

A terminal row's filled quantity is folded into a per-instrument **settled position** before the row is dropped, in memory and in the store, so `position()`, `positions()` and `closable()` stay the same and the ledger stops growing.

- **Engine** (`exec/order_ledger.rs`): `OrderLedger` keeps `settled: BTreeMap<InstrumentId, Decimal>` (signed, buys positive). `settled_qty(&Order)` is a terminal row's signed filled quantity (the `filled` rule of `closable`, equal to `exposure` for terminal rows). `fold_terminal_before(cutoff)` replaces `prune_unfilled_terminal_before`: every terminal row (filled or not) whose `filled_at` (else `created_at`) is before the cutoff is removed and its `settled_qty` added. `position`, `positions` and `closable` add the settled quantity. `add_settled` and `settled` serve restore and tests.
- **Persistence** (`order_ledger.rs`, migration 024 `order_ledger_positions (owner, instrument_json, quantity TEXT, updated_at, PK (owner, instrument_json))`): the blind `prune_terminal_before` leaves the `OrderLedgerRepository` port (it deleted filled rows: item 2). New: `terminal_before(cutoff, limit)`, `settle(&[SettledRow], now)` and `load_positions()`. `settle` runs in one transaction; per row it deletes the terminal row and adds its quantity only when the delete hit a row, so two replicas settling at once add it once. Quantities are exact decimals as text, added in Rust; the position row is locked `FOR UPDATE` on PostgreSQL; a zero position is deleted.
- **Server**: the retention pass pages `terminal_before`, parses each row's order (a corrupt row is logged and kept), and calls `settle`. `restore_order_ledger` loads the positions into each owner's ledger with `add_settled`.
- **Known limit** (item 10 stays): memory folds by fill time, the store by `updated_at`. If a key is resent after memory folded its row but before the store did, the replay records the row again and it is counted twice until a restart. This needs a key resent after 30 days.

1. **Filled rows stay in memory.** `OrderLedger::position()` and `closable()` sum the rows' fills, so retention never drops a row with a fill and the ledger grows with every filled order. Keep a position aggregate per instrument and drop old filled rows into it. Pair with `tantra-ledger` 0019 (order-book snapshot).
2. **Positions from old fills are gone after a restart.** Restore loads only the last 30 days (`ORDER_LEDGER_RETENTION`), and the store prunes older terminal rows, filled ones included. Same fix as item 1, persisted.
4. **Claim committed but reported as failed.** If the driver reports an error after the INSERT committed, a retry replays a row that was never submitted. On the paper venue the next restart cancels it. Since `dfc5291` a 503 also gives the approval back, so an approval retried after such a 503 reaches the same replay. Fix: on a claim error, re-read the row before answering, or store a "claimed, not submitted" state that a replay submits.
5. **Restored open rows have no reason.** They become `Cancelled` with no text, because `Order` has no reason setter for cancels.
6. **Basket legs** are checked against the store only when each leg is approved, not when the basket is staged.
8. **`queue_position`** falls back to 1 (or the batch size) when counting fails after the insert, and is approximate under concurrent enqueues.
9. **Settings.** `approval_ttl` has no CLI flag, and the 30-day retention is a constant, not a setting.
10. **Memory prunes by `created_at`**, the stores by `updated_at` (the in-memory `Order` has no update time), so a long-resting order can leave memory before the store.
11. **`ExecGateway::cancel` drops the id mapping at once**, so a fill not yet drained for that order is skipped.
