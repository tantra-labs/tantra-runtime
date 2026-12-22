# 0065 — Durable order state leftovers

**Status**: open (2026-12-22) · **Severity**: low to medium
**Origin**: gap 0021 and plan 0018 (both closed 2026-12-22; root plan 0027 step 4). Known limits found in review.
**Area**: `tantra-runtime-server` (`orders.rs`, `approvals.rs`, `order_persistence.rs`, `trading_state.rs`), `tantra-runtime-engine` (`exec/order_ledger.rs`, `exec/paper_exchange.rs`)

## Open items

1. **Filled rows stay in memory.** `OrderLedger::position()` and `closable()` sum the rows' fills, so retention never drops a row with a fill and the ledger grows with every filled order. Keep a position aggregate per instrument and drop old filled rows into it. Pair with `tantra-ledger` 0019 (order-book snapshot).
2. **Positions from old fills are gone after a restart.** Restore loads only the last 30 days (`ORDER_LEDGER_RETENTION`), and the store prunes older terminal rows, filled ones included. Same fix as item 1, persisted.
3. **A 503 leaves the key claimed in memory.** Another owner gets 409 for that key until a restart; the same owner can retry.
4. **Claim committed but reported as failed.** If the driver reports an error after the INSERT committed, a retry replays a row that was never submitted. On the paper venue the next restart cancels it.
5. **Restored open rows have no reason.** They become `Cancelled` with no text, because `Order` has no reason setter for cancels.
6. **Basket legs** are checked against the store only when each leg is approved, not when the basket is staged.
7. **An approval is consumed when the order is then refused** (for example the order-ledger 503). The operator must queue it again.
8. **`queue_position`** falls back to 1 (or the batch size) when counting fails after the insert, and is approximate under concurrent enqueues.
9. **Settings.** `approval_ttl` has no CLI flag, and the 30-day retention is a constant, not a setting.
10. **Memory prunes by `created_at`**, the stores by `updated_at` (the in-memory `Order` has no update time), so a long-resting order can leave memory before the store.
11. **`ExecGateway::cancel` drops the id mapping at once**, so a fill not yet drained for that order is skipped.
12. **`PUT /trading-state` and its event append are not atomic.** If the append fails the change is only logged, and other replicas never see it. Consider a 503 for a failed append of a halt.
13. **Tests missing:** two concurrent requests with the same key, on one replica and on two.
