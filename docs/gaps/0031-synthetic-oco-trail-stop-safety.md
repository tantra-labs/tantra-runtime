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

## Decisions (2026-12-22, root plan 0027 step 2)

- **Callers**: only `Dispatcher::dispatch_bracket` builds a `SyntheticOco`, and `Dispatcher` has no production caller. The live adapters (`ZerodhaKiteAdapter`, `AngelOneSmartApiAdapter` with an injected executor) can reach a real broker through it, so the driver must be safe anyway.
- **Re-arm after a partial target fill: cancel the old stop, then submit the new one.** The old stop covers more than is still held; if old and new both rested and fired, the position would turn short. If the cancel fails, the old id goes to `stale_stop_ids` and no new stop is submitted (never two stops). If the new submit fails, the bracket is unprotected. Both cases are reported as a new `OcoAction::StopUnprotected { reason }`, and every later `on_bar` and `trail_stop` first tries to arm a missing stop (after flushing stale cancels).
- **Reconcile needs open orders from the venue.** Provider first: `tantra-exec` `SimExecutionPort` gains `open_orders(now) -> Result<Vec<SimOpenOrder>, String>` with a default `Err` ("not supported by this venue"), implemented for `Arc<T>`, `PaperExchangeExecutor` and the runtime's venue-backed adapters (paper venue; live executor through `fetch_order_book`). `SyntheticOco::reconcile(ts)` drops stale ids the venue no longer lists, retries cancelling those it still lists, cancels any other open stop of this bracket (client ids `#stop.{0..=stop_version}`), and re-arms a missing stop for an open, filled bracket.
- **Typed errors**: `OcoError` replaces `String` in `SyntheticOco::new`, `submit_entry`, `on_entry_fill` and `plan_to_spec*`; `DispatchError::Bracket(String)` keeps its shape (message of the typed error).
- The existing trail (submit new, then cancel old, same quantity) stays as built on 2026-12-09.

**Verification**: tests with a failing mock `BrokerAdapter` at each step; proptest over fill/cancel/trail interleavings in `crates/tantra-runtime-engine/tests/strategy_*`; `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, `cargo test -p tantra-runtime-engine --profile prod`, `make prod`.

## Related

- Plan [0006](../plans/0006-trade-manager-backtest-and-synthetic-brackets.md) (synthetic brackets) partially overlaps.
- Root gap 0010 (idempotency and unknown-outcome handling); `tantra-exec` gap 0004.
- [0028](README.md#closed-gaps) (same crate, dispatch layer).
