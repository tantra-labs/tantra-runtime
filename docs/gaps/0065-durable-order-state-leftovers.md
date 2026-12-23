# 0065 — Durable order state leftovers

**Status**: open (2026-12-22); items 1, 2, 3, 7, 12, 13, 14 and 15 done 2026-12-23 (`dfc5291`, `9dabef8`, `0947140`, `aabd97b`, `3cce6f7`) · **Severity**: low to medium
**Origin**: gap 0021 and plan 0018 (both closed 2026-12-22; root plan 0027 step 4). Known limits found in review.
**Area**: `tantra-runtime-server` (`orders.rs`, `approvals.rs`, `order_persistence.rs`, `trading_state.rs`), `tantra-runtime-engine` (`exec/order_ledger.rs`, `exec/paper_exchange.rs`)

## Done

- 2026-12-23 (`dfc5291`): a failed claim (503) frees the in-memory key (item 3); an approval answered with 503 goes back to pending, a 422 stays consumed (item 7); a failed `trading_state_events` append is a 503 `trading_state_not_replicated` with the change kept on this replica (item 12); tests for two concurrent requests with one key, on one replica and on two (item 13). OpenAPI lists only 200 for these routes, so the new 503 is not in the contract (root plan 0027 step 20).

- 2026-12-23 wave 2 (`9dabef8` engine, `0947140` store, `aabd97b` server; design below): finished rows are folded into settled positions in memory (`fold_terminal_before`) and in the store (`settle`, migration 024 `order_ledger_positions`), so the ledger stops growing and positions survive retention and restarts (items 1, 2). Restore loads every stored row, so an old row no pass has settled yet still counts (review finding). Run: SQLite and PostgreSQL 17 (`order_ledger_tests`, `postgres_tests`, `migrations_tests`), server `retention_tests`, `order_ledger_restore_tests`, `orders_restart_tests`, `approvals_restart_tests`, engine ledger tests; clippy; `make prod`.

- 2026-12-23 wave 3a (`3cce6f7`): `terminal_before` pages by an `(updated_at, ledger_id)` cursor and the retention pass moves past kept rows; pages that settle nothing do not count against the page cap, so corrupt rows never hide later valid rows (item 14). `settle` returns `SettleOutcome`: a row with a corrupt stored position or an overflowing sum is skipped with a typed reason and the rest settles; `RetentionReport::ledger_rows_kept` counts kept rows. A corrupt row is not quarantined: restore still refuses to boot on it, the operator's signal. `add_settled` returns `SettledOverflow` (boot fails), `fold_terminal_before` keeps a row whose fold would overflow, and `position`, `positions`, `closable` and `exposure` saturate (item 15). Run: `order_ledger_tests` on SQLite and PostgreSQL 17, `migrations`, engine `order_ledger_retention_tests`, server `retention_tests`, `order_ledger_restore_tests`, `orders_restart_tests`, `approvals_restart_tests`; clippy; `make prod`. Review leftovers: items 17–19.

## Open items

Wave 3 is split: **3b** items 16 and 4 (the claim path, design below); **3c** items 5, 6, 8–11 and 17–19. The wave 2 design (settled positions) is in git `cbb7117`; one known limit from it stays as item 10: memory folds by fill time, the store by `updated_at`, so a key resent after memory folded its row but before the store did is counted twice until a restart.

### Wave 3b design (2026-12-23)

- **Settled-key tombstones** (item 16): migration 025 `order_ledger_settled_keys (ledger_id PK, owner, settled_at)`. `settle` writes one for every ledger row it deletes (filled or not), in the same transaction. `claim` checks it first and returns `OrderLedgerStoreError::Settled { ledger_id, owner }`. The server answers 409 `client_order_id_expired` to the same owner (its answer is no longer kept) and 409 `client_order_id_in_use` to another. The retention pass prunes tombstones older than `SETTLED_KEY_RETENTION` (365 days), so a key is replayed for 30 days and refused for a year after that. Known limit: a claim that runs while another replica's `settle` is committing can miss the tombstone (read committed). That needs a key resent at the very moment its row is settled, 30 days on.
- **Claim committed but reported failed** (item 4): on a claim error other than `Duplicate` or `Settled`, `claim_key` re-reads the row. If it holds this owner's exact `order_json`, the insert committed and the order is placed (`Claimed`). If there is no row, the answer is 503 and the key is free. If the re-read fails too, `release_claim(ledger_id, owner, order_json)` deletes the row only if it still holds that exact claim-time `order_json` (a submitted order's saved JSON differs, so it is never deleted), and the answer is 503. If the release fails as well, the old limit remains: a retry replays a row that was never submitted. On the paper venue, the next restart cancels it.


4. **Claim committed but reported as failed.** If the driver reports an error after the INSERT committed, a retry replays a row that was never submitted. On the paper venue the next restart cancels it. Since `dfc5291` a 503 also gives the approval back, so an approval retried after such a 503 reaches the same replay. Fix: on a claim error, re-read the row before answering, or store a "claimed, not submitted" state that a replay submits.
5. **Restored open rows have no reason.** They become `Cancelled` with no text, because `Order` has no reason setter for cancels.
6. **Basket legs** are checked against the store only when each leg is approved, not when the basket is staged.
8. **`queue_position`** falls back to 1 (or the batch size) when counting fails after the insert, and is approximate under concurrent enqueues.
9. **Settings.** `approval_ttl` has no CLI flag, and the 30-day retention is a constant, not a setting.
10. **Memory prunes by `created_at`**, the stores by `updated_at` (the in-memory `Order` has no update time), so a long-resting order can leave memory before the store.
11. **`ExecGateway::cancel` drops the id mapping at once**, so a fill not yet drained for that order is skipped.
16. **A key resent after its row was settled is placed again**: nothing in the store remembers it (true before wave 2 with the blind prune too). Keep a key-only tombstone, or document a 30-day key lifetime in the API.
17. **A row another replica already settled is reported as kept** when its position is corrupt or would overflow: the skip check runs before the ledger delete. Totals are right; only `ledger_rows_kept` and the log are wrong.
18. **Two replicas settling overlapping rows can deadlock on PostgreSQL** (position lock, then ledger row). PostgreSQL aborts one batch, which rolls back whole and is retried next pass; no double count.
19. **Untested**: two replicas settling at once (only repeated settles are tested); placeholder cleanup when a skip or a missed delete runs with no existing position; more than 10,000 kept rows in one pass.
