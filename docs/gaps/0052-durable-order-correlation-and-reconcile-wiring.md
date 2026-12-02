# 0052 — No durable order-correlation store or reconcile wiring for live execution

**Status**: open
**Filed**: 2026-12-02 — follow-up to `tantra-exec` gap 0005 (closed) and root gap 0010 · **Severity**: medium
**Area**: `tantra-runtime-persistence`, the live-execution composition root

## What's stubbed or hardcoded

`tantra-exec` now provides the ports for restart-safe order attribution, but only an
in-memory implementation, and nothing in `tantra-runtime` wires them:

- `tantra_exec_core::OrderCorrelationStore` has only `InMemoryOrderCorrelationStore`
  (`tantra-exec/crates/tantra-exec-core/src/correlation.rs`). The `(account, broker_order_id)
  -> client_order_id` map is lost on restart. Orders whose wire tag carries the full UUID
  (Upstox) are re-attributed from the broker order book, but Kite and Angel One tags carry
  only a 96-bit prefix, so after a restart their updates surface as
  `BrokerExecutionEvent::Unmatched` until the store is durable.
- No runtime code constructs `ResilientRouter`, `ReconcilingStream` or the broker order
  streams (`KiteTickerOrderStream`, `UpstoxOrderStream`, `AngelOneOrderStream`,
  `PostbackConfig`), so `ResilientRouter::rehydrate`, `observe_event` and
  `ReconcilingStream::seed_known` are not called anywhere.
- The ledger's `OrderStateMachine` (exec-id dedupe, `tantra-ledger` gap 0017, closed) is
  in memory, so a restart loses the applied fill ids that make replayed fills no-ops.

## Why

Without a durable store and the start-up rehydrate, a restart still loses attribution for
compact-tag brokers, and the OMS can re-apply fills that the broker replays after the
restart.

## How to close it

1. Add a SQLite / PostgreSQL `OrderCorrelationStore` in `tantra-runtime-persistence`.
2. In the live-execution composition root: build the store; wrap each broker order stream
   in `ReconcilingStream` (`with_correlation_store` on the stream, same store); call
   `ResilientRouter::rehydrate()` on start; feed every stream event to
   `ResilientRouter::observe_event`.
3. Persist the OMS order book with its applied fill ids, and seed `ReconcilingStream` from it
   with `seed_known` on start.

**Verification**: restart test: place, kill, restart, receive a replayed fill and a
cancel for the same order; the fill is a `Duplicate`, the cancel reaches the owning account.

## Related

- `tantra-exec` gap 0005 (closed: ports, in-memory store, stream reconcile, SOR rehydrate).
- Root gap 0010 (end-to-end order idempotency).
- `.agents/rules/scalability-and-concurrency.md` §4 (persist `OrderLedger`).
