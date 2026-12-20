# 0019 — Heavy CPU study/sweep work runs inline on Tokio workers; no request timeout or concurrency limit

**Status**: partially closed (2026-12-09)
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: design-flaw · **Severity**: high
**Plan**: [0012](../plans/0012-api-design-review-2026-11.md)

## What's stubbed or hardcoded

Done: `limits.rs` (`ComputePool` semaphore, 429 `compute_saturated`; `request_limits` middleware with global in-flight cap shed as 503, 10 s / 120 s deadlines answering 504, per-caller token bucket 429; `ApiConfig::limits`), `post_sweep` and `post_evaluate` run their kernels through `AppState::compute`; `tests/overload.rs`.

Remaining:

- The other study handlers still run their kernels inline on the worker, outside `ComputePool`: `experimental_analysis.rs` (`post_returns`, `post_intraday`, `post_correlation`, `post_options_overlay`, `post_forecast`, `post_events`, `post_outlier_news`) and `post_recommend_hedge` in `strategy_loop.rs`. Each needs its kernel call wrapped in `state.compute.run(|| ..)`.
- `ComputePool::run` uses `block_in_place` (borrowing closures); it needs a multi-thread runtime to relieve the worker (it runs inline on a current-thread runtime).
- Limits are fixed by `RequestLimits::default()`; no CLI/env/config surface (gap 0026).

## Why

A handful of concurrent `/studies/strategy-loop/sweep` calls pins every worker thread and starves `/orders`, `/stream` and `/health`; the risk-gated order path shares the runtime with unbounded research compute. A slow client or huge sweep has no deadline. Violates `.agents/rules/scalability-and-concurrency.md` §2.1 (no blocking work on Tokio workers).

## How to close it

Wrap the remaining kernels listed above in `state.compute.run`, and expose `RequestLimits` through the serve config.

**Verification**: `tests/overload.rs` — N parallel sweeps while `/health` latency stays bounded; saturation returns 429; a slow handler hits the timeout. Gates: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, targeted `cargo test -p tantra-runtime-api-rest --test overload --profile prod`.

## Related

- Root plan 0019 P3.1 only splits these files (different concern).
- Gap 0025 (sync I/O in auth/SSE paths) is the same rule on the I/O side.
