# 0065 — Durable order state leftovers

**Status**: open (2026-12-22); items 3, 7, 12 and 13 done 2026-12-23 (`dfc5291`) · **Severity**: low to medium
**Origin**: gap 0021 and plan 0018 (both closed 2026-12-22; root plan 0027 step 4). Known limits found in review.
**Area**: `tantra-runtime-server` (`orders.rs`, `approvals.rs`, `order_persistence.rs`, `trading_state.rs`), `tantra-runtime-engine` (`exec/order_ledger.rs`, `exec/paper_exchange.rs`)

## Done

- 2026-12-23 (`dfc5291`): a failed claim (503) frees the in-memory key (item 3); an approval answered with 503 goes back to pending, a 422 stays consumed (item 7); a failed `trading_state_events` append is a 503 `trading_state_not_replicated` with the change kept on this replica (item 12); tests for two concurrent requests with one key, on one replica and on two (item 13). OpenAPI lists only 200 for these routes, so the new 503 is not in the contract (root plan 0027 step 20).

## Open items

Wave 2: items 1 and 2 (position aggregate). Wave 3: items 4–6, 8–11.

1. **Filled rows stay in memory.** `OrderLedger::position()` and `closable()` sum the rows' fills, so retention never drops a row with a fill and the ledger grows with every filled order. Keep a position aggregate per instrument and drop old filled rows into it. Pair with `tantra-ledger` 0019 (order-book snapshot).
2. **Positions from old fills are gone after a restart.** Restore loads only the last 30 days (`ORDER_LEDGER_RETENTION`), and the store prunes older terminal rows, filled ones included. Same fix as item 1, persisted.
4. **Claim committed but reported as failed.** If the driver reports an error after the INSERT committed, a retry replays a row that was never submitted. On the paper venue the next restart cancels it. Since `dfc5291` a 503 also gives the approval back, so an approval retried after such a 503 reaches the same replay. Fix: on a claim error, re-read the row before answering, or store a "claimed, not submitted" state that a replay submits.
5. **Restored open rows have no reason.** They become `Cancelled` with no text, because `Order` has no reason setter for cancels.
6. **Basket legs** are checked against the store only when each leg is approved, not when the basket is staged.
8. **`queue_position`** falls back to 1 (or the batch size) when counting fails after the insert, and is approximate under concurrent enqueues.
9. **Settings.** `approval_ttl` has no CLI flag, and the 30-day retention is a constant, not a setting.
10. **Memory prunes by `created_at`**, the stores by `updated_at` (the in-memory `Order` has no update time), so a long-resting order can leave memory before the store.
11. **`ExecGateway::cancel` drops the id mapping at once**, so a fill not yet drained for that order is skipped.
