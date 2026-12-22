# 0063 — Reconciled fills: algo id after a restart, estimated prices, trade book for every broker

**Status**: open (2026-12-22) · **Severity**: medium (live trading)
**Origin**: `tantra-exec` gap 0019 (closed 2026-12-22, `24d9cc3`; root plan 0027 step 3)
**Area**: `tantra-runtime-engine` (`actors/broker_events.rs`, `actors/execution.rs`), `tantra-runtime-persistence` (`oms_restore.rs`)

`tantra-exec` now builds fills missed by the live stream from the broker's trade book (exact price and time), carries the order's algo id into them, and no longer counts a fill reported without a price as seen. The runtime does not use all of it yet.

## Open items

1. **Algo id after a restart.** `seed_stream` calls `ReconcilingStream::seed_known` only. A fill recovered for an order restored from the store therefore has an empty algo id unless a live fill of that order arrived first. Add the order's algo id to `KnownOrderSeed` (read it from the stored order) and call `ReconcilingStream::seed_algo_id(order_id, algo_id)` in `seed_stream`.
2. **Estimated prices are not marked.** A fill tagged `EventSource::ReconciledEstimate` (derived from the broker's rounded average, because the trade book was missing or did not add up) is booked like an exact one. Record the source with the fill in the portfolio event log and the audit trail, and surface a count, so an operator can check those fills against the contract note.
3. **Trade book for the live adapters.** Only `tantra-exec-zerodha` implements `BrokerExecutor::fetch_trades`. Angel One and Upstox (in `tantra-exec`) fall back to the estimate. Implement them there when one of them is the chosen broker (gap 0053).

## How to close it

Items 1 and 2 here, with `tests/` cases: a restart followed by a recovered fill carries the stored algo id; an estimated fill is recorded as such. Item 3 is filed in `tantra-exec` once a broker other than Zerodha is chosen.

## Related

- `tantra-exec` gap 0019 (provider, closed); this repo's 0053 (broker connection), 0058 (fees in the journal).
