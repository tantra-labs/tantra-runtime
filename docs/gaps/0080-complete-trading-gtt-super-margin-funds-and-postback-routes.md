# 0080 — Missing `/api/v2` routes for order modify/smart/cancel-all/split, GTT/Forever, Super Orders, multi-leg options, margin calculators, funds, position conversion, kill switch, and broker postbacks

**Status**: Open (2026-12-30); plan [`0020`](../plans/0020-canonical-v2-rest-stream-and-typed-openapi-surface.md), root plan [`0037`](../../../docs/plans/0037-systematic-categorized-api-architecture.md)  
**Target Scope**: `tantra-runtime-api`, `tantra-runtime-engine`, `tantra-runtime-server`

## What's stubbed or hardcoded

1. **Untyped & Incomplete `OrdersRequest` (`crates/tantra-runtime-api/src/requests.rs:253-283`)**:
   - `side`, `order_type`, and `tif` are untyped `Option<String>`, `order_type` supports only market/limit with **zero `trigger_price` field** (impossible to place `StopLoss` or `StopLimit` orders over REST), and `variety`, `disclosed_qty`, `algo_id` (`0075`), and `account_id` are missing.
2. **Missing `C1`/`C4`–`C10` REST Endpoints**:
   - **C1 Sessions & eDIS**: No `/sessions/{broker}/{login,renew,egress}` or `/edis/authorizations`.
   - **C4 Core/Smart Orders**: No `PATCH /orders/{id}` (modify), `POST /orders/cancel-all`, `POST /orders/smart` (target `position_size`), or `POST /orders/split` (freeze-qty slicing).
   - **C5 Conditional & Multi-Leg**: No `/gtt` (`Single`/`Oco` Forever/GTT CRUD), `/orders/super` (Dhan Super Order / synthetic OCO legs), or `POST /orders/options-multi` (ATM/ITM/OTM BUY-before-SELL).
   - **C6 Risk & Margins**: No `POST /margins/orders`, `POST /margins/basket`, or `GET|POST /kill-switch` (scoped local + upstream Dhan kill switch).
   - **C7 Books**: No top-level broker/paper `GET /funds`, `GET /positions`, `POST /positions/convert`, `GET /holdings`, or `GET /trades` (day tradebook).
   - **C8–C10 Options, Strategy Lifecycle & Webhooks**: No `/options/{expiries,resolve,greeks,synthetic-future,payoff,expired-bars}`, `POST /strategies/runs/{start,stop,close-all}` with mandatory `mode: "live" | "paper"`, or `POST /postbacks/{broker}`.

3. Wire the new tantra-risk gate (plan 0005 closed, `a5112fe`/`0d47093`/`c6d1693`): route modifies through `RiskGate::check_modify` with a `RestingOrderSnapshot` from the OMS (add the account to it so account halts cover modifies), call `check_order_with_context` with broker margin (`MarginPort`) + ADV20, `check_mcp_gate` before MCP trading tools, `record_account_pnl`/`restore_account_daily_loss` from the loss reporter, and expose `engage/release_kill_switch_by` on `/kill-switch` and `set_restricted_scrips_by`.
4. Adopt the tantra-ledger plan 0008 OMS/ledger (closed, `b592ae5`/`c096331`/`a30df3e`/`cb70e95`): persist `OrderSpec` and the new `OrderRecord` product/variety/trigger fields (`OrderEntryParts.spec`, `oms_restore.rs` sets `None` today), drive modifies through `request_modify(ReplaceDelta)`, send the broker calls in `Transition.oco_action`, keep GTTs in the OMS GTT book, size with `evaluate_risk_budget_marked`, and block margin / accrue MTF via `DoubleEntryLedger`.

## Why

The initial `/api/v2` surface covered research/studies, portfolio accounting, and basic paper market/limit order placement before systematic multi-broker execution parity (`tantra-exec` plan `0006`) was mapped.

## How to close it

1. Type `OrdersRequest` against `tantra-core` (`core 0024`) including `trigger_price`, `variety`, `disclosed_qty`, and `AlgoId`.
2. Implement and scope-gate the C1, C4–C10 routes in `tantra-runtime-server` delegating to `tantra-exec` (`exec 0021, 0022`), `tantra-market` (`market 0029, 0030`), `tantra-risk` (`risk 0021, 0022`), and `tantra-ledger` (`ledger 0032, 0033`), ensuring `semi_auto` approval mode never queues stale cancels/modifies.
3. Regenerate `openapi.v2.json` + all 5 clients and verify with integration tests in `crates/tantra-runtime-server/tests/` (`make prod`).

## Progress

Waves (2027-01-01; items 3-4 are folded into the waves whose routes need them):

- **W1 typed `OrdersRequest`** (planned): `side` (`OrderSideDto`, lowercase `buy`/`sell`; was `LedgerSideDto`), `order_type` (`OrderKindDto`: `market`/`limit`/`stop_market`/`stop_limit`), `tif` (`TimeInForceDto`: `day`/`ioc`/`gtc`; today the paper route ignores `tif` and stores every row as `Day`, and `fok` was documented but never supported), new `trigger_price` (stop-limit gets a real limit distinct from its trigger; a stop order without `trigger_price` keeps the legacy `price` = trigger form), `variety` (core `OrderVariety`; the paper route takes only `regular`, others refused with 422), `disclosed_qty` (validated `0 < d <= qty`; no effect on paper fills). Stored approval rows with a legacy unknown `tif` decode as `day` (what the old server did). `algo_id` stays with gap 0075, `account_id` with the live books wave.
- **W2** `PATCH /orders/{id}` (modify through `RiskGate::check_modify` + `RestingOrderSnapshot`) and `POST /orders/cancel-all`; `semi_auto` never queues cancels/modifies.
- **W3** books: `GET /funds`, `/positions`, `/holdings`, `/trades`, `POST /positions/convert`.
- **W4** `POST /margins/{orders,basket}`, `GET|POST /kill-switch` (scoped), restricted scrips.
- **W5** `/gtt` CRUD, `/orders/super`, `/orders/options-multi`, `/orders/smart`, `/orders/split` (ledger plan 0008 OMS adoption: `OrderSpec`, `ReplaceDelta`, GTT book, OCO).
- **W6** `/options/{expiries,resolve,greeks,synthetic-future,payoff,expired-bars}`.
- **W7** `/sessions/{broker}/*`, `/edis/authorizations`, `/strategies/runs/*` (mandatory `mode`), `POST /postbacks/{broker}`.
