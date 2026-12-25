# 0073 — `tantra-runtime-engine` links the concrete `tantra-exec-router`

**Status**: open (2026-12-25, found by the phase B full suite) · **Severity**: medium
**Area**: `crates/tantra-runtime-engine` (`actors/account_router.rs`, `actors/live.rs`, `Cargo.toml`)

## What's stubbed or hardcoded

- Since `2ed072c` (per-account routing, gap 0053) the engine depends on `tantra-exec-router` for `ResilientRouter`, `SorConfig` and `BrokerCostModel`. The architectural guard `tests/strategy_dependency_rules.rs::no_concrete_exec_dependencies` allows only `tantra-exec-core` and `tantra-exec-paper` and now fails.

## Why

The engine must reach brokers only through ports injected at the composition root (`.agents/rules/architecture-and-coupling.md` ban 3); guards are never weakened.

## How to close it

1. Build the `ResilientRouter` (and cost model) in `tantra-runtime-server`'s composition root and inject it into the account router as `Arc<dyn BrokerExecutor>` (plus a small cost-model port in `tantra-exec-core` if the engine needs costs).
2. Drop `tantra-exec-router` from the engine's `[dependencies]`; `strategy_dependency_rules` passes unchanged.
