# 0053 — No live-execution composition root for the actor pipeline

**Status**: open
**Filed**: 2026-12-02 — follow-up to gap 0052 (closed) and root gap 0010 · **Severity**: medium
**Area**: `tantra-runtime-engine` (`actors`), the binary composition root (see gap 0026)

## What's stubbed or hardcoded

Restart-safe execution now has every building block (gap 0052, closed), but only the
tests assemble them:

- No production code builds the actor `Supervisor`, a live broker order stream
  (`KiteTickerOrderStream`, `UpstoxOrderStream`, `AngelOneOrderStream`, `PostbackConfig`)
  or `ResilientRouter`.
- So nothing calls, on start: `restore_oms` → `ExecutionActor::with_restored` +
  `with_order_persistence`; `SqlxOrderCorrelationStore::load` + `CorrelationWriter::run`;
  `ReconcilingStream::new` + `seed_stream` + `spawn_execution_pump` per account;
  `ResilientRouter::rehydrate`; and `ResilientRouter::observe_event` per stream event.
- `spawn_execution_pump` returns the stream error on its `JoinHandle` and stops; nothing
  watches the handle (see gap 0029).

## Why

Until a composition root wires these, a live process still loses compact-tag attribution
and applied fill ids across a restart. The parts are tested in isolation
(`crates/tantra-runtime-engine/tests/actors_restart_recovery_tests.rs`), not in a running server.

## How to close it

1. Add a live-execution bootstrap, part of the single composition root in gap 0026, that
   performs the start-up sequence above for each configured broker account. Use the
   order's `client_id` as the stream account.
2. Route the `ExecutionActor` broker through `ResilientRouter`, calling `rehydrate()` on
   start and feeding pumped events to `observe_event`.
3. Supervise the pump handles: restart them with backoff, or halt trading on repeated
   failure (gap 0029).

**Verification**: a spawn-the-bootstrap test that places an order, restarts the process
state from the same database, and observes reconcile-driven cancel attribution; `make prod`.

## Related

- Closed gap 0052 (durable store, OMS restore, actor event consumption).
- Gaps 0026 (single composition root), 0029 (supervision), 0034 (audit-write errors).
- Root gap 0010 (closed).
