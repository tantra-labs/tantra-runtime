# 0081 — `/api/v2/stream` hard-wired to `paper_accounts`, missing `bars`/`greeks`/`trading_state`/`modify_order` frames, and binary broker session health

**Status**: Open (2026-12-30); plan [`0020`](../plans/0020-canonical-v2-rest-stream-and-typed-openapi-surface.md), root plan [`0037`](../../../docs/plans/0037-systematic-categorized-api-architecture.md)  
**Target Scope**: `tantra-runtime-server` (`stream.rs`, `probes.rs`, `bootstrap.rs`), `tantra-runtime-api`

## What's stubbed or hardcoded

1. **Paper-Only WebSocket Multiplexer**: `stream_handler` (`crates/tantra-runtime-server/src/stream.rs:69`) binds every connection to `state.paper_accounts.for_caller(&caller.0)`, so live broker order/fill/position events and live risk-gated WS commands cannot flow over `/api/v2/stream`.
2. **Missing Channels & `modify_order` Op**: `Channel` (`stream.rs:79-86`) implements only `quotes`, `depth`, `orders`, `fills`, `portfolio`, and `research`—omitting `bars` (promised in `design 0006` §3), `greeks`, `positions`, `trading_state` (risk halts / kill-switch broadcasts), and `approvals`, omits 20-level depth subscription selection, and `Command` (`stream.rs:139`) has `place_order` and `cancel_order` but no `modify_order`.
3. **No 3-State Broker `SessionHealth` or Feed Freshness `age_ms`**: Runtime probes and `/session` lack `SessionHealth::{Valid, Expired, Inconclusive}` (`$HOME/tmp/FinceptTerminal` pattern), risking false session invalidation during Dhan HTTP-401 (`DH-904/805`) or AngelOne HTTP-403 rate-limit bursts, and stream frames carry no topic `age_ms` / `Provenance`.

## Why

`/api/v2/stream` (`design 0006` R2d) consolidated legacy paper WebSockets before `LiveExecution` (`0053`) and multi-broker WS feeds (`market 0029`) were wired into `AppState`.

## How to close it

1. Parameterize `/api/v2/stream` by explicit caller-authorized execution pipe (`mode=paper|live|readonly`) routed through `SharedRiskEngine` and `ExecutionGateway`.
2. Add `bars`, `greeks`, `positions`, `trading_state`, and `approvals` channels, `depth` `levels: 5 | 20`, `modify_order` command, and `Provenance`/`age_ms` metadata on `StreamFrame`.
3. Wire 3-state `SessionHealth` + 90s feed-stall metrics into `/sessions` and `/readyz` (`0074`), verified in `crates/tantra-runtime-server/tests/` (`make prod`).
