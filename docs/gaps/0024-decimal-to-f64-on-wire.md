# 0024 — Float conversions of Decimal money on the wire and in feed/exec glue

**Status**: partially closed (2026-12-09)
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: design-flaw · **Severity**: medium
**Plan**: [0012](../plans/0012-api-design-review-2026-11.md)

## What's stubbed or hardcoded

Done: bars are `tantra_core::Bar` end to end (2026-12-21, `tantra-market` plan 0008); `/approvals` price/qty are decimal strings; `Account.leverage` is `Decimal`; sweep fitness ranks by `Decimal` net P&L (serialised as a decimal, no `unwrap_or(0.0)`); `ticks_file::equity_curve` takes and returns `Decimal`; tape `lot_size`/`tick_size` parse as `Decimal` and a non-positive or unrepresentable value is an error.

Remaining (upstream-owned wire types):

- Quotes and trades (`wire::QuoteTick`, `wire::TradeTick`) are f64 and are converted with `Decimal::from_f64_retain(..).unwrap_or_default()` in `market.rs`, `state.rs`, `experimental_analysis.rs`, engine `chat_market.rs` and `strategy_runner.rs`: 100.1 becomes 100.0999…, and an unconvertible value becomes 0. This includes the quote derived from the last bar's close.
- `ticks_file.rs` NDJSON tick prices/sizes and `paper_serve.rs` `Instrument::new(.., lot_size: f64, tick_size: f64)` are f64 because the feed wire types are (same provider gap); the Decimal-to-f64 conversion is now checked, not defaulted, in `paper_serve.rs`.

## Why

Breaks the zero-floats rule (`.agents/rules/interface-first-and-modularity.md` §2.3, `.agents/rules/coding-and-ddd.md` Rust). `0.1`-style prices and large quantities round-trip lossy, `lot_size`/`tick_size` as f64 can mis-round tick validation, and `unwrap_or(0.0)` hides conversion failure as a valid price. `approval.rs` also forms a second decimal-as-number wire convention next to `tantra-core` decimal-string serde.

## How to close it

File the provider gap so the `tantra-market` wire tick and `Instrument` carry `Decimal`, then drop the f64 conversions listed above.

**Verification**: proptest decimal round-trip for approvals and tape parsing; golden approval JSON; a conversion failure surfaces as an error, never `0`. Gates: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, targeted `cargo test -p tantra-runtime-server --profile prod`.

## Related

- Provider: `tantra-market` (wire ticks and `Instrument` f64; see its price/exact-decimal ingestion gap 0011).
- Root gap 0015 (pricing and quant math single source) and root gap 0014 (Position/account model) for `Account` shape.
