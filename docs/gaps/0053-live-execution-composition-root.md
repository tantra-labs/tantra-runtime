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

## Design (2026-12-21)

- **Fills never reach the portfolio**: `ExecutionActor` persists a fill and stops; nothing sends `PortfolioMsg::ProcessFill`. The `fills` table becomes the outbox: one feeder per account sends, in id order, every fill its portfolio event log (gap 0036) lacks, and retries until accepted. Normal running, retry and crash recovery are the same query, and a slow portfolio cannot delay orders. The actor only signals the feeder, and queues a fill whose insert failed for retry. Repeated feed failure halts trading.
- **Unknown order outcome**: the actor marks an order rejected on every `place_order` error, including `OutcomeUnknown`, where the broker may hold it. It must stay `PendingNew` and be looked up by client order id until found (then acknowledged). It is never rejected automatically; an unresolved one keeps raising an error metric.
- **`fills` rows**: `executed_at` stores the insert time instead of the fill time, and `trade_id` is unique across accounts, so an equal id from another order is dropped silently. The first is fixed; the second becomes an error.
- **One `ResilientRouter` per account.** The router fails over between its registered accounts, but an order's `client_id` names whose account must trade. One shared router could execute client A's order on client B's account. An `AccountRouter` (`BrokerExecutor`) picks the router by `client_id`, refuses an unknown or missing account, and refuses a cancel whose broker order id is owned by more than one account.
- **`LiveExecution::start`** (engine, `actors/live.rs`) takes injected brokers and stream factories, never concrete vendors. Order: migrate check, restore OMS, load correlations, rehydrate routers, rebuild portfolios, start supervisor, start pumps, schedule the day-end job. Any failure stops start-up; nothing trades on partial state.
- **Pump supervision**: a failed stream is rebuilt from its factory with backoff and re-seeded from the database. Repeated failure halts trading globally.
- **`ExecutionActor` restart** restores its OMS from the database (gap 0029, item 1).
- **Server**: `ServeConfig` gets an optional live configuration, off by default. Choosing a vendor and its credentials is the operator's decision and is not defaulted.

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
