# Gap 0076 — Livermore Pivotal Loop, Pyramid Tranches & Sector-Breadth Wiring

- **Status**: Open (2026-12-28)
- **Plan**: root [`0034`](../../../docs/plans/0034-livermore-market-key-and-pivotal-trading.md) (`0027` §4)
- **Target Scope**: `tantra-runtime-api`, `tantra-runtime-engine`, `tantra-runtime-server`

## Problem

`StrategyLoopRequest` and `BacktestEngine` support `ElephantEdge` and `MammothFootprint` modes, but cannot yet run `MarketKeyEngine` / `PivotalBreakoutFilter` / `PivotalTimeStopPolicy`, multi-tranche favorable-only pyramiding, or sector-group ("sister stock") breadth pre-filtering.

## Required Changes

1. Add `LoopEntryTriggerMode::LivermorePivotal` and `LoopStopPolicyMode::PivotalTimeStop` to `tantra-runtime-api` and `strategy_loop.rs`.
2. Wire `BacktestEngine` / `PositionSizer` to support probe + favorable-only pyramid add-on tranches (`livermore_pyramid` preset) and `NoAveragingDown` risk policy.
3. Expose sector-group breadth confirmation in screener / `StrategyLoopRequest` context.
4. Regenerate `openapi.v2.json` and all 5 client bindings (`scripts/check_openapi_drift.py` green).

## Verification

- `make prod`, `scripts/check_openapi_drift.py`, and targeted `strategy_loop` integration tests pass.
