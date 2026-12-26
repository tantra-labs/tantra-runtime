# 0075 — Per-caller/strategy SEBI `AlgoId` (retire global `REST_ALGO_ID`) and cap `dispatch.rs` body reads

- **Severity**: medium
- **Source**: Remaining R1 item from retired `tantra-runtime` plan `0012` and P1.1 from retired root plan `0019`

## Gap

1. `tantra-runtime-server/src/{orders.rs, state.rs}` tags every REST order with the single global `REST_ALGO_ID = "rest-api"` (`tantra-runtime-engine/src/exec/order_ledger.rs:21`), sharing one SEBI algo id across callers and strategies.
2. `tantra-runtime-server/src/dispatch.rs:108,150,160` still calls `axum::body::to_bytes(..., usize::MAX)` without a `MAX_HTTP_BODY_BYTES` cap.

## Exit Criteria

- Derive `AlgoId` per `(caller, strategy)` via an `AlgoRegistry` port rather than sharing `REST_ALGO_ID`.
- Replace `usize::MAX` in `dispatch.rs` with a bounded `MAX_HTTP_BODY_BYTES` limit returning HTTP 413 on overflow.
