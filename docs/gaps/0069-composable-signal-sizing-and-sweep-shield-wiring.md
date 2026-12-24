# 0069 — Composable `PositionIntent` → `PositionSizingActor` wiring & `Sweep-Shield` runner support

**Status**: open
**Filed**: 2026-12-24 · **Kind**: ddd / loose-coupling · **Severity**: medium
**Needs**: `tantra-core` gap `0019`, `tantra-market` gap `0026`

## What's stubbed or hardcoded

- `StrategyActor` (`actors/strategy.rs`) already chains optionally into `PositionSizingActor` (`actors/sizing.rs`) via `PositionSizingMsg::SizeOrder`, while `strategy/strategy.rs` emits `OrderIntent` directly and `strategy_loop.rs` / `strategy_runner.rs` hardcode Elephant Edge pipeline wiring.
- Runtime adapters do not yet cleanly route `tantra-core::PositionIntent` (`core 0019`: zone-native `StopInvalidationMode`, `PartialLadderSpec`) through `PositionSizingActor` (`PositionSizer` + `tantra_ledger::sizing::Portfolio`) $\to$ `RiskActor` (`RiskEngine`) $\to$ `ExecutionActor` via injected traits/ports.
- `RuntimeStrategyRunner` and `StrategyLoopRequest` (`tantra-runtime-api`) do not yet support `Sweep-Shield` underlying-close invalidation (1-bar mild-poke probation vs. instant exit), `E1/E2` + `3R/5R/7R` partial scaling, or `mammoth_footprint` study parameters.

## Why

Using Tantra's existing actor & hexagonal pipeline (`PositionIntent` $\to$ `PositionSizer` port $\to$ `RiskEngine` gate $\to$ `Arc<dyn BrokerExecutor>`) keeps signal extraction, portfolio sizing, risk enforcement, and order execution strictly decoupled across bounded channels—avoiding monolithic strategy logic and eliminating duplicate sizing code.

## How to close it

1. Wire `PositionIntent` / `StopInvalidationMode` / `PartialLadderSpec` (`core 0019`) cleanly between `Strategy` / `StrategyActor` and `PositionSizingActor` via L0 ports (zero concrete strategy or broker coupling).
2. Compose `tantra-market-compute` `DynamicEqEngine`, `SeparatedZoneBuilder`, `CandlePatternClassifier`, and `SweepShieldStopPolicy` (`market 0026`) behind trait injection in `RuntimeStrategyRunner` / `StrategyLoop` (supporting underlying spot/futures `Sweep-Shield` invalidation and `E1/E2` + `3R/5R/7R` partial legs).
3. Extend `StrategyLoopRequest` (`tantra-runtime-api`) and regenerate `schema/openapi.v2.json` (+ downstream TS/Python clients per plan `0027` rule 7).

**Verification**: `cargo fmt --check`, `cargo clippy --workspace --all-targets --profile prod -- -D warnings`, targeted integration tests (`strategy_loop`, `actors_phase8_tests`, `openapi_conformance`), `make prod`.

## Related

- Upstream: `tantra-core` gap `0019`, `tantra-market` gap `0026`; sibling: `tantra-strategies` gap `0022`, `tantra-runtime` gap `0055`.
