# HANDOFF — tantra-runtime

**Date**: 2026-12-29 · Branch: `main` · Cross-repo context: `.agents/HANDOFF.md` in the
`tantra-labs` superproject.

## Open gaps (order: root plan 0027)

- Plan 0020 (root plan 0037 step 53): gap 0079 items 1-2 done (2027-01-01, `56fd569`..wave 3): wire `v2`, zero `AnyValue` in `openapi.v2.json` enforced by `openapi_conformance`, responses declare `ResponseEnvelope<T>`, raw transports marked; canonical `OrderDto` with decimal-string quantities/prices + `product` (wire change), core `InstrumentKind` (`commodity`), `EXCHANGE:SYMBOL` path ids (legacy `SYMBOL.EXCHANGE` still accepted), journal DTOs in `tantra_runtime_api::trade_journal`. Left in 0079: broker order ids/variety/algo on `OrderDto` (with 0080), approval-queue id form, dropping the legacy path fallback. Gap 0080 is split into waves W1-W7 (gap doc); W1 done (typed `OrdersRequest`: enums for side/order_type/tif, `trigger_price`, `variety`, `disclosed_qty`; request `tif` now reaches the row). W2 done (`PATCH /orders/{id}` via `check_modify` + paper `amend_order_full`, `POST /orders/cancel-all`, stops reach the risk gate as stop orders). Next: 0080 W3 (books: `/funds`, `/positions`, `/holdings`, `/trades`, `POST /positions/convert`), then W4-W7, then 0081 (mode-aware `/stream`).
- Operator-blocked: `0053` item 3 (Dhan credentials/accounts/opening cash, watched live trial),
  `0054` (risk reference data vs real NSE).
- `0055` live broker path for Python `LiveContext`; `0074` OTLP export (config wired, crate not yet
  in `Cargo.lock`); `0075` per-caller `AlgoId` + `dispatch.rs` body caps; `0064` limits across
  replicas; `0067` yfinance bars stopgap (real source: tantra-data plan 0013, root step 37).

## Recently completed (git history)

- Root plan 0037 step 52 (2026-12-31): adopted tantra-exec plan 0006 `BrokerExecutor` API. `AccountRoute`/`AccountRouter` cancel and modify take core `CancelRequest`/`ModifyRequest` (order_id required); the execution actor cancels with the instrument remembered at placement, else `cancel_request_from_book`; the Zerodha sync adapter resolves cancels from the order book; `BrokerError::Unsupported` maps to a broker rejection. Also: Black-76 chain Greeks (`a9a4eb0`), AngelOne network identity (`d52aa47`), core `PortError` from the market store (`fa5b6f9`). New C1-C10 routes for these ports are gap 0080.
- Root plan 0033 (2026-12-29, `0a1018d`): positions (on load in `document_for`), rebalance/impact bodies, block deals and alert universes use `InstrumentId::canonical_listing`; interim suffix retries removed.
- Root plan 0027 runtime work through step 8 code items (2026-12-27): live execution config +
  holdings checks, `/readyz` live health, OMS pending flags restore (`031`), session lease (`030`,
  `4e6f7a9`), alerts (`029`), trade plans, rebalance `execute: true`, one audit sink, single route
  table + generated clients, metrics/drain. Closing records: `docs/gaps/README.md` used-number list.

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
