# 0029 — Supervisor never supervises: no restart loop, and restart cannot recover state

**Status**: open
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: design-flaw · **Severity**: high
**Plan**: [0013](../plans/0013-engine-design-review-2026-11.md)

## Progress (2026-12-09)

Done in `crates/tantra-runtime-engine/src/actors/supervisor.rs`: each actor sits behind a `Mailbox` (stable bounded front sender plus relay into the current actor's private channel), so a restarted actor gets a fresh receiver while peer senders stay valid; a monitor task owns the handles in a `JoinSet`, restarts failures with exponential backoff and a maximum restart intensity (`SupervisionPolicy`), `AllForOne` restarts siblings, a crash of the risk or execution actor halts trading globally until both are alive again (given up and left halted when the intensity is exceeded), `RiskActor` keeps its in-flight ack set across restarts (`with_in_flight`) next to the shared `SharedRiskEngine`, `shutdown_gracefully` returns a typed `ShutdownError` and aborts stuck actors, and `kill_actor` provides the chaos hook. Tests: `tests/supervision_tests.rs` (6).

## What's stubbed or hardcoded

- `ExecutionActor` restarts empty: its OMS and order index are not snapshotted or restored by the supervisor (`restore_oms` / `with_restored` exist but the spawner does not call them).
- Messages already inside a dead actor's private channel are lost (their `reply_to` drops, so callers fail closed).
- The supervisor is still not linked into a production binary (root plan 0019 §4.2).
- `spawn_with_*` take the strategy by value, so the strategy actor is only restartable through `Supervisor::spawn` with a factory.

- Fixed (review): a clean exit of the risk/execution actor outside shutdown halts and restarts; recovery clears only the supervisor's own halt via audited `resume_global_by`; market-data subscriptions survive restarts; helper-task panics and monitor panics are logged.

## How to close it

1. Persist and restore OMS state across an `ExecutionActor` restart (via `tantra-runtime-persistence`, see [0021](0021-durable-trading-state.md)) and call it from the execution spawner.
2. Link the supervisor into the composition root ([0053](0053-live-execution-composition-root.md)).

**Verification**: restart test that kills the execution actor with open orders and asserts the restored OMS; `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, `cargo test -p tantra-runtime-engine --profile prod`, `make prod`.

## Related

- [0021](0021-durable-trading-state.md) (halt state persistence), [0022](0022-observability-health-readiness.md) (health snapshot, drain), 0030 (closed).
- Root plan 0019 §4.2 (supervisor not linked into a binary) is independent of this design gap.
