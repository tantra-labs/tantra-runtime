# 0065 — Durable order state leftovers

**Status**: open (2026-12-22); items 1–4, 7 and 12–16 done 2026-12-23 (`dfc5291`, `9dabef8`, `0947140`, `aabd97b`, `3cce6f7`, `2d49379`) · **Severity**: low to medium
**Origin**: gap 0021 and plan 0018 (both closed 2026-12-22; root plan 0027 step 4). Known limits found in review.
**Area**: `tantra-runtime-server` (`orders.rs`, `approvals.rs`, `order_persistence.rs`, `trading_state.rs`), `tantra-runtime-engine` (`exec/order_ledger.rs`, `exec/paper_exchange.rs`)

## Done

- 2026-12-23 (`dfc5291`): a failed claim (503) frees the in-memory key (item 3); an approval answered with 503 goes back to pending, a 422 stays consumed (item 7); a failed `trading_state_events` append is a 503 `trading_state_not_replicated` with the change kept on this replica (item 12); tests for two concurrent requests with one key, on one replica and on two (item 13). OpenAPI lists only 200 for these routes, so the new 503 is not in the contract (root plan 0027 step 20).

- 2026-12-23 wave 2 (`9dabef8` engine, `0947140` store, `aabd97b` server; design below): finished rows are folded into settled positions in memory (`fold_terminal_before`) and in the store (`settle`, migration 024 `order_ledger_positions`), so the ledger stops growing and positions survive retention and restarts (items 1, 2). Restore loads every stored row, so an old row no pass has settled yet still counts (review finding). Run: SQLite and PostgreSQL 17 (`order_ledger_tests`, `postgres_tests`, `migrations_tests`), server `retention_tests`, `order_ledger_restore_tests`, `orders_restart_tests`, `approvals_restart_tests`, engine ledger tests; clippy; `make prod`.

- 2026-12-23 wave 3a (`3cce6f7`): `terminal_before` pages by an `(updated_at, ledger_id)` cursor and the retention pass moves past kept rows; pages that settle nothing do not count against the page cap, so corrupt rows never hide later valid rows (item 14). `settle` returns `SettleOutcome`: a row with a corrupt stored position or an overflowing sum is skipped with a typed reason and the rest settles; `RetentionReport::ledger_rows_kept` counts kept rows. A corrupt row is not quarantined: restore still refuses to boot on it, the operator's signal. `add_settled` returns `SettledOverflow` (boot fails), `fold_terminal_before` keeps a row whose fold would overflow, and `position`, `positions`, `closable` and `exposure` saturate (item 15). Run: `order_ledger_tests` on SQLite and PostgreSQL 17, `migrations`, engine `order_ledger_retention_tests`, server `retention_tests`, `order_ledger_restore_tests`, `orders_restart_tests`, `approvals_restart_tests`; clippy; `make prod`. Review leftovers: items 17–19.
- 2026-12-23 wave 3b (`2d49379`): migration 025 `order_ledger_settled_keys`; `settle` writes a tombstone for every row it deletes, `claim` returns `Settled`, and the server answers 409 `client_order_id_expired` to the owner and `client_order_id_in_use` to anyone else. Tombstones are pruned 365 days after settling (`SETTLED_KEY_RETENTION`), so a key is replayed for 30 days and refused for a year from settling (item 16). After a claim error `claim_key` re-reads the row: this owner's exact claim means the insert committed and the order is placed; no row is a 503 with the key free; an unreadable row is released (`release_claim` deletes only the unchanged claim-time row), then 503 (item 4). Run: `order_ledger_tests`, `migrations_tests` on SQLite and PostgreSQL 17, `postgres_tests`; server `orders_restart_tests`, `approvals_restart_tests`, `retention_tests`, `order_ledger_restore_tests`; clippy; `make prod`. Review leftovers: items 20, 21 and additions to 19.

## Open items

Wave 3c is left: items 5, 6, 8–11 and 17–21. The wave 2 design (settled positions) is in git `cbb7117`; one known limit from it stays as item 10: memory folds by fill time, the store by `updated_at`, so a key resent after memory folded its row but before the store did is counted twice until a restart.

### Wave 3c design (2026-12-23)

Three runs, one after another: **3c-1** store (items 17, 18, 19, 21), **3c-2** server and engine (items 5, 6, 8, 9, 10, 11), **3c-3** `tantra-ui` serve flags (item 9's consumer). Item 20 moves to its own gap (0066), because it needs a "claimed, not submitted" state machine.

- 17: `settle` locks the ledger row (still there and terminal) before checking the position, so a row another replica already settled is neither counted as kept nor deleted.
- 18: `settle` sorts its rows by `(owner, instrument_json, ledger_id)`, so every replica takes the locks in the same order and two of them cannot deadlock.
- 21: `claim` is one `INSERT ... SELECT ... WHERE NOT EXISTS (tombstone)`; on PostgreSQL both `claim` and `settle` take `pg_advisory_xact_lock(hashtextextended(ledger_id, 0))` first, so a claim waits for a settle of the same key and then sees its tombstone. SQLite runs one writer at a time, so the single statement is enough.
- 19: tests for two concurrent settles of the same rows, placeholder cleanup with no earlier position, a settled key resent by another caller, and `release_claim` failing (a 503 with the row kept: gap 0066).
- 5: a restored open row on the paper venue becomes `Cancelled` with a reason (`with_reject_reason`, "cancelled at restart").
- 6: staging a basket checks every leg's key in the order-ledger store; a key already there is a 409 for that index.
- 8: the approval store's `enqueue` and `enqueue_all` return each item's exact rank, computed in the same transaction as the insert, by `(queued_at, queue_id)` among pending items. If counting fails, the insert rolls back and the answer is a 503.
- 9: the order-ledger retention becomes a setting (`ServeOrdersConfig::order_retention`, `AppState::order_ledger_retention`, default 30 days). The `--approval-ttl` and `--order-retention-days` flags of `tantra serve` come in 3c-3.
- 10: `replay` answers without loading a row into memory when memory would already have folded it (terminal, with fill time, else creation time, before the retention cutoff), so a resent key no longer counts a folded fill twice.
- 11: `ExecGateway::cancel` keeps the id mapping, and the drain removes it once the exchange order is finished and its fills have been drained.

5. **Restored open rows have no reason.** They become `Cancelled` with no text, because `Order` has no reason setter for cancels.
6. **Basket legs** are checked against the store only when each leg is approved, not when the basket is staged.
8. **`queue_position`** falls back to 1 (or the batch size) when counting fails after the insert, and is approximate under concurrent enqueues.
9. **Settings.** `approval_ttl` has no CLI flag, and the 30-day retention is a constant, not a setting.
10. **Memory prunes by `created_at`**, the stores by `updated_at` (the in-memory `Order` has no update time), so a long-resting order can leave memory before the store.
11. **`ExecGateway::cancel` drops the id mapping at once**, so a fill not yet drained for that order is skipped.
17. **A row another replica already settled is reported as kept** when its position is corrupt or would overflow: the skip check runs before the ledger delete. Totals are right; only `ledger_rows_kept` and the log are wrong.
18. **Two replicas settling overlapping rows can deadlock on PostgreSQL** (position lock, then ledger row). PostgreSQL aborts one batch, which rolls back whole and is retried next pass; no double count.
19. **Untested**: two replicas settling at once (only repeated settles are tested); placeholder cleanup when a skip or a missed delete runs with no existing position; more than 10,000 kept rows in one pass; a settled key resent by another caller (`client_order_id_in_use`, only the owner's 409 is tested on the server); `release_claim` itself failing.
20. **Re-read and release both fail** after a claim that committed: the answer is 503 but the row stays, so a retry replays it as accepted although it never reached the venue (the old item 4 behaviour, now only after three store failures in a row). On the paper venue the next restart cancels it. Full fix: a "claimed, not submitted" state that a replay submits.
21. **A claim racing a settle commit can miss the tombstone**: the tombstone check and the insert are separate statements. Needs a key resent at the very moment its row is settled, 30 days on. An `INSERT ... WHERE NOT EXISTS` narrows the window.
