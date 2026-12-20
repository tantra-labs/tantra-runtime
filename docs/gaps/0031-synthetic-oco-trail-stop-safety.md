# 0031 — Synthetic OCO `trail_stop` can leave a position unprotected and corrupts its own state on partial failure

**Status**: open
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: design-flaw · **Severity**: high
**Plan**: [0013](../plans/0013-engine-design-review-2026-11.md)

## Progress (2026-12-09)

`SyntheticOco::trail_stop` is now submit-new-then-cancel-old under a versioned client id (`stop_leg_client_id_versioned`, `#stop.{n}`); a rejected replacement rolls the tracker back and leaves the old stop resting; a failed cancel of the superseded stop leaves the new stop resting, queues the old id (`stale_stop_ids`) and retries on the next trail or bar; `trail_stop` returns the typed `TrailError`. Tests: `synthetic_oco_tests::trail_atomicity` (2).

## What's stubbed or hardcoded

- `crates/tantra-runtime-engine/src/strategy/synthetic_oco.rs` `on_bar`: a partial target fill cancels the resting stop (`stop_broker_id.take()`) without re-arming it for the runner quantity, so the runner has no resting stop until the next `trail_stop`.
- An interrupted trail is resumable only in memory (`stale_stop_ids`); it is not reconciled against broker state after a restart.
- The rest of the driver still returns `Result<_, String>` (root plan 0019 P3.3).

- Fixed (review): the trail version uses `checked_add` (`TrailError::VersionExhausted`); stale-stop cancel retry failures are logged and counted (`stale_cancel_failures`).

## How to close it

1. Re-arm the stop for the remaining quantity right after a partial target fill (submit new, then cancel old) and update the lifecycle test that currently asserts `stop_broker_id` is `None`.
2. Reconcile `stale_stop_ids` and the resting stop against broker open orders on resume.
3. Replace the remaining `String` errors with a typed enum.

**Verification**: tests with a failing mock `BrokerAdapter` at each step; proptest over fill/cancel/trail interleavings in `crates/tantra-runtime-engine/tests/strategy_*`; `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, `cargo test -p tantra-runtime-engine --profile prod`, `make prod`.

## Related

- Plan [0006](../plans/0006-trade-manager-backtest-and-synthetic-brackets.md) (synthetic brackets) partially overlaps.
- Root gap 0010 (idempotency and unknown-outcome handling); `tantra-exec` gap 0004.
- [0028](0028-strategy-crate-concrete-executor-and-nested-runtime.md) (same crate, dispatch layer).
