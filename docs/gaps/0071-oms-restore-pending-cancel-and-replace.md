# 0071 — OMS restart restore cannot carry pending cancel or replace requests

**Status**: open (2026-12-25)
- **Owner:** `tantra-runtime` (`tantra-runtime-persistence`: `oms_restore.rs`; `tantra-runtime-engine`: `actors/execution.rs`, `actors/live.rs`); provider `tantra-ledger` (gap 0019, closed 2026-12-25: `OrderBookSnapshot`, `OrderStateMachine::{to_snapshot, restore}`)
- **Root plan:** 0027 step 8 (resting live orders)

## What's stubbed or hardcoded
- `restore_oms` rebuilds the `OrderStateMachine` from the `orders` and `fills` tables with `register_order`. The tables have no place for the OMS side flags: a pending cancel (`request_cancel`) or a pending quantity amend (`request_replace`) is lost on restart.
- Today nothing in the runtime sets those flags: cancels go straight to the broker (`synthetic_oco.rs`, `paper_exchange.rs`), and nothing calls `request_cancel` or `request_replace`. So nothing is lost yet; the first live cancel or amend that goes through the OMS makes this real.
- The ledger's `OrderBookSnapshot` does not hold the idempotency window either; the REST idempotency keys are durable on their own (`order_ledger`, runtime plan 0018).

## Why
After a restart with a cancel in flight, the restored order looks live: a late cancel ack is still applied (`cancel_acked` does not need the flag), but `is_cancel_requested` answers false, so a strategy or the UI may send a second cancel or treat the order as resting. A pending amend is forgotten the same way.

## How to close it
1. When live orders are cancelled or amended through the OMS (step 8), persist the two flags: either nullable `cancel_requested_at` and `pending_replace_qty` columns on `orders` (SQLite and PostgreSQL migrations), or an `oms_snapshots` row written from `OrderStateMachine::to_snapshot` on each request and at day-end archive.
2. `restore_oms` restores them (`OrderStateMachine::restore`, or `request_cancel`/`request_replace` on the rebuilt entries).
3. Test: request a cancel and an amend, restart from the database, and check `is_cancel_requested` and `pending_replace_quantity`.

## Verify
`make prod`; `cargo test -p tantra-runtime-persistence --profile prod --test oms_restore_tests`; `cargo test -p tantra-runtime-engine --profile prod --test actors_restart_recovery_tests`.
