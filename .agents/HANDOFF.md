# HANDOFF — tantra-runtime

**Date**: 2026-12-25 · Branch: `main` · Full cross-repo context: `.agents/HANDOFF.md` in the
`tantra-labs` superproject.

## Latest batch: root plan 0027 step 18 (gap 0022 closed), 2026-12-25

- `520b820`: `GET /metrics` (admin scope) serves the actor `MetricsCollector` (names now `tantra_*`) and the `tantra-exec` broker series; live execution reports into the served collector. `/readyz` reports `draining` and is 503 once shutdown starts; `serve_with_config` waits `drain_grace`, stops accepting and returns `TimedOut` after `drain_timeout` (`server.limits.drain_grace_ms`/`drain_timeout_ms`, `--drain-grace-ms`/`--drain-timeout-ms`). `tantra-runtime --log-format text|json` with `RUST_LOG`.
- Run: `probes` (4), `drain_metrics` (5), `drain_config` (2), `route_registry` (6), `serve_config_precedence` (11), `runtime_binary` (3), `overload` (7), engine `actors_observability_audit_tests` (2); server clippy; `make prod`.
- Remainder: gap 0074 (broker/feed/actor readiness, SSE streams end on drain, OTLP), with step 8.
- Next: step 19, root plan [0029](../../docs/plans/0029-one-audit-sink.md) (one audit sink; auth audit file chained). Then steps 20 and 21; phase C full suites when the phase closes.

## Prior batches (2026-12-21 to 2026-12-24)

Durable order state and claims (gaps 0065, 0066), reconciled fills (0063), PostgreSQL suite (0060, `scripts/test-postgres.sh`), plan 0018 phases A–E (durable idempotency, approvals, retention, operator state across replicas), synthetic OCO stops (0031), daily-loss limit (plan 0017, 0059), exact quotes and trades, trade journal fees (0058 d), gaps 0053/0036/0029. Closing records: `docs/gaps/README.md`.

## Older batches

- Batches before 2026-12-21 (plan 0014, T7–T17 tracks, slice status, older follow-ups) were trimmed on 2026-12-24; full text: git history of this file before that date.

## Do not regress

- Zero in-file `#[test]` / `#[cfg(test)]` in `crates/*/src/`.
- Strict canonical `prod` profile (`target/prod`); `make prod` before saying done.
- Zero floats in all financial accounting (`rust_decimal::Decimal`); no wall-clock/random inside
  sim state machines — state transitions take explicit `DateTime<Utc>`/IDs from callers.
- ADR 0018 order gate, algo registration in the executor, `TestBarReader` fixture bars,
  `service.rs` queue-full `RateLimited`, `live_quotes.rs::read_fallback`.
- WebSocket tests must always give the awaited stream a timeout (a hung `ws_stream.next()`
  blocks the whole workspace run).
- Explicit clock at the adapter boundary: `BrokerAdapter::{submit_order, cancel_order}` take
  `now: DateTime<Utc>`; per-venue monotonic `FILL-####` fill IDs; caller-owned
  `client_order_id` minting (`OrderIntent::into_order_with_id` /
  `Dispatcher::dispatch_intent_with_id`).
- One `tantra serve` per profiles directory (in-process-only write lock); the chat agent's
  alert store depends on the same constraint (`chat_alerts.rs`).

## Decisions & Discoveries

- **Docs source of truth**: `tantra-runtime/docs/design/code-*.md` are the
  per-crate references; tantra-docs pages link to them rather than
  duplicating facts (single writer per fact). Gap citations inside the design
  docs name the owning repos' `docs/gaps/*` (`tantra-data` 0005–0008,
  `tantra-market` 0001).
- **Alert storage = `Profile.alerts`, no new store**: gap 0004 had already mapped ui-web's
  `AlertMeta[]` onto the opaque field with no server change; making the chat agent a second
  writer reuses that contract instead of duplicating a store. DTO round-trips ui-web exactly
  (camelCase, decimal-string `price`, `createdAt` date string, `triggeredAt` optional ISO).
  Port contract: caller mints ids, duplicates rejected; `Triggered` never flipped by
  enable/disable; unknown id → `Ok(None)`.
- `BrokerAdapter` trait has no consumers outside `tantra-runtime-strategy` (verified) —
  signature extensions are safe; the pairwise-adapter economic-parity test intentionally stays
  on the random-ID path.
- `tantra_runtime_api::chat_adapters::RuntimeMarketReader` is a seedable test adapter: empty
  block-deals store ⇒ `PortError::unavailable` (gap 0005 citation); seeded ⇒ filter matches.
  Same honest-stub shape as `FeedMarketReader`'s unconfigured path (gap 0007 item 6;
  `FeedMarketReader::block_deals` now reads real projections when wired via
  `with_block_deals`). Agent plan 0006 Phase 4 added
  the same shape for `set_options_chain` (keyed by underlying, empty ⇒ unavailable citing
  `tantra-market/docs/gaps/0001`) and `set_corporate_actions` (empty ⇒ unavailable citing
  `tantra-data/docs/gaps/0008`); expiry filters match on calendar day, not exact instant.
- `chat_content.rs::FeedContentReader` takes no ports and answers every call with an explicit
  `unavailable` (gap 0006 news / gap 0007 filings citations): `ContentReader` is a new port with
  exactly one implementor (alert-port precedent — no seedable test adapter until a consumer
  needs one), so it needs nothing from `AppState` today.
