# 0021 — Order ledger, approval queue and exec maps are process-memory only and grow without bound

**Status**: partially closed 2026-12-09; open items below.
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: design-flaw · **Severity**: high
**Plan**: [0012](../plans/0012-api-design-review-2026-11.md) · implementation: [0018](../plans/0018-durable-order-state.md) (2026-12-22)

## Done

- Operator halts and risk-gate state are persisted (`risk_snapshots`, restored in `bootstrap.rs`, corrupt snapshot fails boot) and the `PUT /trading-state` handler writes it.
- Durable approval queue: migration `014_approval_queue`, `tantra_runtime_persistence::ApprovalStore` (bounded atomic enqueue, single decision, wall-clock expiry, retention); restart round-trip tests in `crates/tantra-runtime-persistence/tests/approvals_tests.rs`.
- Order retention: `OrderStore::prune_terminal_before` (fills and audit rows are kept).
- Durable optimistic-concurrency versions (closed runtime gap 0057).

## What's stubbed or hardcoded

- `crates/tantra-runtime-engine/src/runtime/approval.rs` still uses the in-memory `ApprovalQueue` (`VecDeque`, `Instant`); `ApprovalStore` is not wired in and has no port trait in `tantra-runtime-api`.
- `crates/tantra-runtime-server/src/orders.rs` `OrderLedger` (orders, refusals, owners) is three unbounded in-memory maps; a restart loses idempotency keys, so a client retry of `POST /orders` after a crash can re-place the order. `state.rs` documents "a restart empties it".
- `crates/tantra-runtime-engine/src/exec/paper_exchange.rs` `ledger_to_broker`, `broker_to_ledger`, `cum_qty`, `last_seen_fills` are unbounded and unpersisted.
- `state.rs`: `chat_sessions` in-memory fallback; `strategy_loops`.
- The `jobs` table exists (migration 015, gap 0032 closed); a halt on one replica is not seen by another until restart (no `LISTEN/NOTIFY` or polling).

## How to close it

1. Define `OrderRepository` / `ApprovalRepository` ports (typed `PortError`) in `tantra-runtime-api`; implement over `OrderStore` / `ApprovalStore`.
2. Back `ApprovalQueue` and `OrderLedger` idempotency by the stores; restore in `prepare_server`; fail closed (halted) if the load fails.
3. Call `prune_terminal_before` / `purge_decided_before` from a scheduled retention task; bound the exec maps.
4. Cross-replica halt via Postgres `LISTEN/NOTIFY` or polling.

**Verification**: restart round-trip tests at the API level — place an order, drop, rebuild from the same DB, idempotent replay returns the same order; pending approvals persist. Gates: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, targeted `cargo test -p tantra-runtime-persistence --profile prod`, `make prod`.

## Related

- Extends root plan 0019 P2.7 (file stores / persistence wiring for portfolio, profile, run stores); see also root plan 0022.
- Closed gap 0036 (portfolio event log, `portfolio_events`).
