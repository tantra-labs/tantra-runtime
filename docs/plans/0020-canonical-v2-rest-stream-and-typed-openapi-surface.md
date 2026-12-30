# 0020 — Canonical `/api/v2` REST, Mode-Aware `/stream`, Postback Webhooks, and 100% Typed OpenAPI 3.1 Surface

**Status**: Proposed (2026-12-30)  
**Master Plan**: root [`0037`](../../../docs/plans/0037-systematic-categorized-api-architecture.md)  
**Target Scope**: `tantra-runtime` (`tantra-runtime-api`, `tantra-runtime-engine`, `tantra-runtime-persistence`, `tantra-runtime-server`)

---

## 0. Executive Summary & Objective

Bring `tantra-runtime` (L3 Central House) to full, production-grade `C1`–`C12` API completeness: eliminate every `AnyValue` operation and `"put": null` PathItem key from `openapi.v2.json`, unify `EXCHANGE:SYMBOL` wire identifiers and `API_VERSION = "v2"`, deliver the missing trading/broker/derivatives REST routes (order modify, cancel-all, smart order, freeze-sliced split order, GTT/Forever, Super Order, multi-leg options, single & basket margin calculator, funds, position conversion, Black-76 option Greeks/synthetic-future/expired-bars, scoped kill switch, mandatory-`mode` strategy runs, and broker postback webhooks), and upgrade `/api/v2/stream` from paper-only to a mode-aware multiplexed stream with 3-state broker `SessionHealth`.

---

## 1. Context & Gaps Covered

| Gap | Summary |
|---|---|
| [`0079`](../gaps/0079-openapi-v2-anyvalue-null-methods-and-wire-version-drift.md) | Replace 89 `AnyValue` responses & 25 `AnyValue` requests in `openapi.v2.json` with `schemars` DTOs, omit `null` PathItem methods, fix `wire::API_VERSION = "v2"`, add `HttpMethod::Patch` & `WRITE_PATHS`, unify `EXCHANGE:SYMBOL` path parsing, and retire local `Order`/`InstrumentKind` forks |
| [`0080`](../gaps/0080-complete-trading-gtt-super-margin-funds-and-postback-routes.md) | Add typed `OrdersRequest` (`trigger_price`, `variety`, `disclosed_qty`), `PATCH /orders/{id}`, `POST /orders/{cancel-all,smart,split,options-multi}`, `/gtt/*`, `/orders/super/*`, `/margins/{orders,basket}`, `/funds`, `/positions/convert`, `/options/{expiries,resolve,greeks,synthetic-future,payoff,expired-bars}`, `/kill-switch`, `/sessions/*`, `/strategies/runs/*` (mandatory `mode`), `/postbacks/{broker}`, and semi-auto cancel/modify queue bypass |
| [`0081`](../gaps/0081-mode-aware-multiplexed-stream-and-3state-session-health.md) | Upgrade `/api/v2/stream` to mode-aware (`paper`\|`live`\|`readonly`) with `bars`, `greeks`, `positions`, `trading_state`, `approvals` channels + `modify_order` op, and surface 3-state `SessionHealth::{Valid, Expired, Inconclusive}` + feed freshness (`age_ms`) |

---

## 2. Component Specifications & Phases

### Phase 1 — 100% Schema-Typed OpenAPI 3.1 & Wire Unification (`0079`)
1. Require compile-time typed `RouteMeta` (`request_schema`, `response_schema`) on every JSON `RouteTable` builder method (exempting raw WebSocket upgrades `/stream`, `/acp` and JSON-RPC `/mcp`), add `#[serde(skip_serializing_if = "Option::is_none")]` on OpenAPI `PathItem` operations, and enforce zero `AnyValue` in `openapi_conformance` tests.
2. Set `tantra_runtime_api::wire::API_VERSION = "v2"`, add `Provenance` + `next_cursor` to `ResponseEnvelope.meta`, add `HttpMethod::Patch`, update `WRITE_PATHS`, parse `EXCHANGE:SYMBOL` natively in `/bars/{id}`, `/depth/{id}`, `/instruments/{id}`, and `/quotes?ids=`, and replace `wire.rs` `pub type Order = OrderRequest` + local `orders.rs` forks with one canonical stateful `OrderDto` (`order_id`, `client_order_id`, `exchange_order_id`, `status`, `product`, `variety`, `order_type`, `price`, `trigger_price`, `qty`, `filled_qty`, `avg_fill_price`, `reject_reason`, `algo_id`, `timestamps`).

### Phase 2 — Complete `C1`–`C9` Trading, Margin, Options & Postback Endpoints (`0080`)
1. **Orders & Conditional Lifecycle (`C4`–`C5`)**: Typed `OrdersRequest` (`OrderSide`, `OrderType` incl. `StopLoss`/`StopLimit` + `trigger_price`, `OrderVariety`, `Product`, `TimeInForce`, `disclosed_qty`, per-caller `AlgoId` closing `0075`), `PATCH /orders/{id}`, `POST /orders/cancel-all`, `POST /orders/smart`, `POST /orders/split`, `GET|POST /gtt`, `GET|PATCH|DELETE /gtt/{id}`, `GET|POST /orders/super`, `PATCH|DELETE /orders/super/{id}/legs/{leg}`, and `POST /orders/options-multi` (BUY-before-SELL). In `semi_auto` approval mode, queue placements with expiry TTL while executing/blocking cancels and modifies directly without stale queueing.
2. **Sessions, Risk/Margins, Books, Options & Postbacks (`C1`, `C6`–`C10`)**: `/sessions/{broker}/{login,renew,egress}`, `/edis/authorizations`, `GET|POST /kill-switch` (local scopes + Dhan upstream `/v2/killswitch`), `POST /margins/{orders,basket}`, `GET /funds`, `GET /positions`, `POST /positions/convert`, `GET /holdings`, `GET /trades`, `/options/{expiries,resolve,greeks,synthetic-future,payoff,expired-bars}`, `POST /bars/backfill` (closing `0067`), `POST /strategies/runs/{start,stop,close-all}` (mandatory `mode: "live" | "paper"`, `force_live` exit routing), and `POST /postbacks/{broker}` (CSRF-exempt, signature-verified, deduped with Order WS).

### Phase 3 — Mode-Aware `/api/v2/stream` & 3-State Session Health (`0081`)
- Route `/api/v2/stream` subscriptions and commands (`place_order`, `modify_order`, `cancel_order`) to the caller's requested/authorized execution pipe (`paper` or `live` via `SharedRiskEngine`), add `bars`, `greeks`, `positions`, `trading_state`, and `approvals` channels with `Provenance`/`age_ms`, and expose `SessionHealth::{Valid, Expired, Inconclusive}` on `/readyz` and `/sessions`.

### Verification
- Regenerate `schema/openapi.v2.json` and all 5 downstream clients (`python3 ../scripts/check_openapi_drift.py` green), negative auth/risk/body-cap/idempotency tests in `crates/tantra-runtime-server/tests/`, `cargo fmt --check`, `cargo clippy --workspace --all-targets --profile prod -- -D warnings`, `make prod`.
