# 0068 — `runtime_strategy_runner_computes_real_metrics_and_errors_without_data` finds no trades

**Status**: open (2026-12-24)
**Filed**: 2026-12-24 · **Kind**: failing test · **Severity**: medium

## What's stubbed or hardcoded

- `cargo test -p tantra-runtime-server --profile prod --test strategy_loop`: 6 pass, 1 fails at `tests/strategy_loop.rs:638`, `assert!(bt["total_trades"].as_u64().unwrap() >= 1)`.
- It has failed since `e21be62` switched the runner to `ElephantFootprintExtractor` (Elephant Edge v4) and was still failing after `4e6a13f`. The fixture bars that produced trades with the old zone extractor no longer pass the v4 filters (first-touch revisit, Plus-2 breakout, EMA/ADX/RSI regime gate, opposing R:R).

## Why

The test is the only end-to-end check that the strategy runner computes real metrics from trades. While it fails, a runner that never trades passes unnoticed.

## How to close it

1. Give the test a fixture that produces trades under the v4 filters (or pin the old zone model for this test, if the runner still offers it), keeping the `>= 1` assertion.
2. `--test strategy_loop` passes 7/7.
