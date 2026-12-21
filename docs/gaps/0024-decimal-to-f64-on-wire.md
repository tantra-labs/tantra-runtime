# 0024 — Float conversions of Decimal money on the wire and in feed/exec glue

**Status**: partially closed (2026-12-21)
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: design-flaw · **Severity**: medium
**Plan**: [0012](../plans/0012-api-design-review-2026-11.md)

## What's stubbed or hardcoded

Done: bars are `tantra_core::Bar` end to end (2026-12-21, `tantra-market` plan 0008); `/approvals` price/qty are decimal strings; `Account.leverage` is `Decimal`; sweep fitness ranks by `Decimal` net P&L (serialised as a decimal, no `unwrap_or(0.0)`); `ticks_file::equity_curve` takes and returns `Decimal`; tape `lot_size`/`tick_size` parse as `Decimal` and a non-positive or unrepresentable value is an error.

Done 2026-12-21: quotes and trades are exact end to end (`tantra-market` plan 0009). The price-collar check computes in `Decimal`, and a quote with one priced side is no longer averaged with zero.

Remaining (provider: `tantra-market` gap [0024](../../../tantra-market/docs/gaps/0024-instrument-reference-data-is-f64.md)):

- `wire::Instrument` lot size, tick size and strike are f64: `paper_serve.rs` `Instrument::new(.., lot_size: f64, tick_size: f64)` (checked conversion, not defaulted) and the tick-grid check in `orders.rs`.

## Why

Breaks the zero-floats rule (`.agents/rules/interface-first-and-modularity.md` §2.3, `.agents/rules/coding-and-ddd.md` Rust). `0.1`-style prices and large quantities round-trip lossy, `lot_size`/`tick_size` as f64 can mis-round tick validation, and `unwrap_or(0.0)` hides conversion failure as a valid price. `approval.rs` also forms a second decimal-as-number wire convention next to `tantra-core` decimal-string serde.

## How to close it

Close the provider gap so `Instrument` carries `Decimal`, then drop the f64 conversions listed above.

**Verification**: proptest decimal round-trip for approvals and tape parsing; golden approval JSON; a conversion failure surfaces as an error, never `0`. Gates: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, targeted `cargo test -p tantra-runtime-server --profile prod`.

## Related

- Provider: `tantra-market` gap 0024 (`Instrument`).
- Root gap 0015 (pricing and quant math single source) and root gap 0014 (Position/account model) for `Account` shape.
