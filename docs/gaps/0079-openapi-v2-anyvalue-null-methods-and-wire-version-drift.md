# 0079 — 89/130 `AnyValue` OpenAPI v2 operations, `null` `PathItem` verbs, `wire::API_VERSION = "v1"`, forked `Order`/`InstrumentKind`, and `SYMBOL.EXCHANGE` path drift

**Status**: Open (2026-12-30); plan [`0020`](../plans/0020-canonical-v2-rest-stream-and-typed-openapi-surface.md), root plan [`0037`](../../../docs/plans/0037-systematic-categorized-api-architecture.md), root gap [`0035`](../../../docs/gaps/0035-openapi-v2-anyvalue-and-wire-id-fragmentation.md)  
**Target Scope**: `tantra-runtime-api`, `tantra-runtime-server` (`openapi.rs`, `route_table.rs`, `routes.rs`, `orders.rs`, `market.rs`)

## What's stubbed or hardcoded

1. **89 Untyped Responses, 25 Untyped Requests & `null` Verbs in `openapi.v2.json`**:
   - Out of 130 operations in `crates/tantra-runtime-server/schema/openapi.v2.json`, 89 `200` responses and 25 `POST`/`PUT`/`PATCH` request bodies emit `{"title": "AnyValue"}` because `RouteMeta.{request_schema,response_schema}` is optional on `RouteTable`.
   - Every `PathItem` in `openapi.v2.json` serializes `"get": null, "post": null, "put": null, "patch": null, "delete": null` for unused methods instead of omitting `None` keys.
2. **Stale `API_VERSION = "v1"`, Missing `HttpMethod::Patch` & Forked DTOs**:
   - `crates/tantra-runtime-api/src/wire.rs:33,44` defines `pub const API_VERSION: &str = "v1"` (`ApiVersion::default()` stamps `"v1"`) and `SCHEMA_VERSION: &str = "4"` (conflicting with `tantra_core::SCHEMA_VERSION = 24`).
   - `wire.rs:344` `HttpMethod` omits `Patch`; `WRITE_PATHS` (`wire.rs:444`) omits `POST /orders/basket`; `wire.rs:582` aliases `pub type Order = OrderRequest` while `tantra-runtime-server/src/orders.rs:47` forks `Order`, `OrderStatus`, `OrderType`, and `RejectReason` locally; `wire.rs:781` forks a 10-variant `InstrumentKind`.
3. **`SYMBOL.EXCHANGE` Path Parsing vs `EXCHANGE:SYMBOL` Domain Standard**:
   - `parse_instrument_id` (`tantra-runtime-api/src/market.rs`) expects `RELIANCE.NSE` on `/bars/{id}` and `/depth/{id}` while `/portfolios`, `/universes`, and `tantra-core` (`Plan 0033`) use `NSE:RELIANCE`.

## Why

`RouteTable` (`design 0006` R1) enforced auth scopes and body caps first while leaving `RouteMeta` schema registration opt-in, and `wire.rs` retained pre-R5 `v1` defaults.

## How to close it

1. Make typed `schemars` request/response hooks mandatory on JSON `RouteTable` entries, omit `None` methods when serializing OpenAPI `PathItem`s, and add a CI assertion rejecting `AnyValue` on JSON REST endpoints.
2. Update `wire::API_VERSION` to `"v2"`, add `Provenance` + `next_cursor` `EnvelopeMeta`, add `HttpMethod::Patch`, unify `OrderDto` and `tantra_core::InstrumentKind`, and accept canonical `EXCHANGE:SYMBOL` across all path and query parameters.
3. Regenerate `openapi.v2.json` and all 5 generated clients (`check_openapi_drift.py` green; `make prod`).

## Progress

- **Wave 1 (done 2026-12-31)**: `wire::API_VERSION = "v2"`; `PathItem` omits unused verbs (`: null` count 521 -> 101; the rest are `"requestBody": null`, next wave); `HttpMethod::Patch`; `WRITE_PATHS` gains `POST /orders/basket`; `ResponseEnvelope.meta: Option<EnvelopeMeta { provenance, next_cursor }>` (not yet filled). `SCHEMA_VERSION = "4"` stays: it is the runtime journal wire version (ADR 0012), not `tantra_core::SCHEMA_VERSION`. `info.version` stays `2.0.0` (document semver). OpenAPI and all 5 clients regenerated.
- **Wave 2a (done 2026-12-31)**: 25 market/orders/approvals/alerts operations typed (`AnyValue` 115 -> 86); new DTOs in `tantra_runtime_api::order_flow`; mirror DTOs for foreign types (`PriceAlert`, `BlockDeal`, engine `Order`, order-event page, approval item) are pinned by round-trip tests in `tantra-runtime-server/tests/schema_mirror_tests.rs`. Found: the order routes serialize the engine ledger row (`tantra_runtime_engine::exec::order_ledger::Order`, hand-written `Serialize`), not `wire::Order` (= `OrderRequest`), and emit quantity/price/fill fields as **JSON numbers**. `LedgerOrderDto` mirrors that with `Decimal` + `rust_decimal::serde::float`; the canonical `OrderDto` item below must move them to string decimals (a wire change for clients). Responses register `ResponseEnvelope<T>` through `RouteTable::with_enveloped_response` (the body `success(..)` really sends); before this, 28 operations declared the envelope and 38 the bare payload, so wave 2d normalizes the 38 legacy bare registrations (check `tantra-ui-web` `npx tsc --noEmit`). `GET /instruments/{id}` now uses `InstrumentDto` (`id` is the `EXCHANGE:SYMBOL` string, not the struct `InstrumentId`). Body-less POSTs (`/positions/close`, `/alerts/evaluate`, `/approvals/{id}/approve|reject`, `/orders/{id}/cancel`) still carry a synthesized `AnyValue` request body (wave 2d).
- **Wave 2b (done 2027-01-01)**: 27 portfolio/portfolios/profile/reports operations typed (`AnyValue` 86 -> 54), registration-only (handlers already returned typed DTOs). `PortfolioDocumentDto` (`tantra_runtime_api::portfolio_flow`) mirrors the persistence `PortfolioDocument` (round-trip test); free-form client blobs in `Profile`/`LayoutsResponse` use the schema-only `profile::FreeFormJson`.
- **Wave 2c (done 2027-01-01)**: 30 backtests/sweeps/strategies/dossiers/library/trade-journal/meta operations typed (`AnyValue` 54 -> 16). `JsonSchema` derived on real types (`RunManifest`, `RunKind`, `Resolved*`, journal DTOs; `RunId` hand schema), `HealthResponse` (`research_flow`) and three journal DTOs replace `json!` bodies; library responses are opaque Python-library JSON (`FreeFormJson`). `GET /backtests/{id}/events` is SSE (exempt in 2d). Left for 2d: `POST /trade-journal/{accounts,notes}` answer `201` but the schema sits under `200`; `BacktestResponse.assumptions` is a nested bare `serde_json::Value`; journal DTOs still live in `tantra-runtime-server/src/trade_journal.rs` rather than `tantra-runtime-api`.
- **Open**: `AnyValue` (about 85 JSON routes; WS `/acp`, `/ws/chat`, `/stream`, JSON-RPC `/mcp` and `/openapi.json` are exempt), mandatory schema hooks + CI assertion, `Order`/`InstrumentKind` forks, `EXCHANGE:SYMBOL` path parsing.
