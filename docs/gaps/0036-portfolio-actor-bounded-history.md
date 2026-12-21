# 0036 — `PortfolioActor` keeps an unbounded `fills_history` of whole-account clones

**Status**: open
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: design-flaw · **Severity**: medium
**Plan**: [0013](../plans/0013-engine-design-review-2026-11.md)

## What's stubbed or hardcoded

- `crates/tantra-runtime-engine/src/actors/portfolio.rs`: `fills_history` (bounded ring now) is in memory only; see Progress.

## Why

Memory grows O(fills x positions) per day and the history is not persisted, so portfolio state is lost on any actor restart. Fractional quantities (fractional-share markets, crypto) are silently ignored, so the portfolio disagrees with the broker. `unwrap` on a request path breaks `.agents/rules/coding-and-ddd.md` §2 (no panics in production `src/`).

## How to close it

Persist and replay the fill history (see Progress).

**Verification**: proptest in `crates/tantra-runtime-engine/tests/actors_*` on fill sequences asserting bounded memory and quantity round-trip; test for the invalid-quantity error; `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, `cargo test -p tantra-runtime-engine --profile prod`, `make prod`.

## Progress (2026-12-09)

- Done: `InvalidQuantity` / `InvalidFill` (no `unwrap_or(0)`), no `unwrap` on the `"default"` account, per-fill entries hold only the traded `HeldPosition`, the history is a bounded ring (`with_history_capacity`, default `DEFAULT_HISTORY_CAPACITY`; oldest evicted, `evicted_fills()` counts them), realized PnL is a running total independent of eviction, and the ledger `Transaction` is built with `Transaction::try_new` (gap 0058 c).
- Still open: the history is not persisted, so portfolio state is lost on actor restart. `GetTaxSummary` now fails closed with `PortfolioError::TaxWindowTruncated { evicted_fills }` once any fill was evicted (reply type is `Result<TaxSummary, PortfolioError>`), so it never under-reports; a complete summary after eviction needs the persisted log. Close by persisting a `PortfolioEvent` log via `tantra-runtime-persistence` (ledger `PortfolioState::{apply, from_events, to_snapshot}` from `tantra-ledger` gap 0019 are the building blocks) and rebuilding on start.
- 2026-12-21 (gap 0058 d): the actor also holds the double-entry journal of the current period. Past periods are in `day_end_archives`; entries since the last rollover are lost on restart, like the fill history. The same persisted log should rebuild both.

## Related

- Closed `tantra-runtime` gap 0017 (per-caller paper accounts); [0021](0021-durable-trading-state.md) (persistence).
- `tantra-ledger` gap 0022 (bounded state and snapshots), gap 0015 (`apply_fill` ignores side).
