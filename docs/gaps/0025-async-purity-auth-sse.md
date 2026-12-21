# 0025 — Sync file/NDJSON/audit I/O and wall-clock reads inside async request paths

**Status**: partially closed (2026-12-09)
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: design-flaw · **Severity**: medium
**Plan**: [0012](../plans/0012-api-design-review-2026-11.md)
**Checked against the code 2026-12-21**: Direct `Utc::now()` calls left in `reports.rs`, `state.rs`, `portfolio.rs` (three), `risk_reference.rs`, `auth.rs` and `risk_persistence.rs`.

## What's stubbed or hardcoded

Done: `Clock` port (`clock.rs`, `AppState::with_clock`) used by `trade_journal.rs`, `alerts_routes.rs` and `PUT /trading-state`; the token file is reloaded by a background thread (`FileTokenStore`, no per-request I/O); auth audit lines go through a bounded queue to one writer thread that fsyncs per batch; the SSE journal tail reads on `spawn_blocking`; the operator journal append runs on `spawn_blocking`.

Remaining:

- Wall-clock reads without the port: `exec.rs` (`Utc::now` fallbacks at the order-cancel and position-snapshot sites), `chat_market.rs` (`as_of: Utc::now()` x3 and the `date_naive()` adapter), the audit entry timestamp in `auth.rs`.
- The auth audit file is not hash-chained or rotated; it should reuse the `tantra-runtime-persistence` audit ledger (gap 0033) / `tantra-exec-core` audit WAL.
- No test yet drives the audit queue under back-pressure (a full queue drops the newest line and logs it).

## Why

Auth is on every request: a slow disk or NFS mount stalls a worker per call (`.agents/rules/scalability-and-concurrency.md` §2.1). The auth audit lines are not fsynced, not rotated and not hash-chained, unlike the `tantra-exec` audit WAL, which SEBI retention needs.

## How to close it

Thread the `Clock` into the remaining sites, and route the auth audit through the hash-chained ledger.

**Verification**: tests with a fixed `Clock` (deterministic timestamps in journal/alerts/exec); token-file change picked up without per-request I/O; audit writer back-pressure test; hash-chain verification of the audit file. Gates: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, targeted `cargo test -p tantra-runtime-server --profile prod`.

## Related

- Root plan 0019 P2.7 already lists `auth.rs` among sync-I/O files, so only the audit-WAL and `Clock` parts are new here.
- Root gap 0023 (tamper-evident audit unification); gap 0033 (runtime audit ledger) and `tantra-exec` gap 0009 (audit WAL integrity).
- Gap 0019 (blocking compute on workers).
