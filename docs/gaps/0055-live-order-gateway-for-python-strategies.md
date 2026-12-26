# 0055 — Live order gateway for Python `LiveContext` hosts: consumer wiring and live broker path remain

**Status**: partial (2026-12-20)
**Filed**: 2026-12-03 — provider side of `tantra-strategies` gap 0009 (root gap 0013) · **Kind**: missing feature · **Severity**: medium

## Done (provider REST surface, caller-scoped, behind the shared risk gate)

The gateway protocols `cancel` / `open_orders` / `positions` / `drain_events` now have REST
backing on the paper account of the authenticated caller:

- cancel: `POST /api/v2/orders/{id}/cancel`; open orders: `GET /api/v2/orders` (filter
  `status` client-side); positions: `GET /api/v2/portfolio/positions`;
- order events: `GET /api/v2/orders/events?after=<seq>&limit=` (`OrderLedger` event log, strictly
  increasing `seq`, 4096-event ring, `dropped: true` when the cursor fell off so the client
  resyncs from `GET /orders`). Test `tests/order_events.rs`.
- Order submission already goes through `POST /orders` and the shared `SharedRiskEngine` gate.
- Consumer gateway & resting stops (items 1 & 4, 2026-12-26): `RestExecutionGateway` in `tantra-strategies/tantra_strategies/sdk/rest_gateway.py` implements `ExecutionGateway`, `CancellableGateway`, `OpenOrdersGateway`, `PositionsGateway`, `EventSourceGateway` (with `dropped=true` resync), and `StopOrderGateway` (`submit_stop` / `replace`); `WheelSdkBridge`/`BasketWheelSdkBridge` are host-driven (`on_fill`) with `advisory` dropped (`tantra-strategies` gap 0009 closed).

## What's still missing

1. ~~The `tantra-strategies` gateway implementation over these routes and dropping `advisory`~~ — done (2026-12-26).
2. Live-broker backing: these routes are backed by the paper exchange. Routing the same surface
   to real broker accounts goes through `LiveExecution::risk_sender` (built, gap 0053; no account configured yet) and
   `Arc<dyn BrokerExecutor>` injection; never wire concrete brokers in strategy code (deferred to Step 8).
3. Order events are not persisted (restart-safe resync is `GET /orders` + the 0021 durable state).
4. ~~Resting stops (`submit_stop` / `replace`)~~ — done on `StrategyContext`/`SimulatedContext`/`LiveContext`/`RestExecutionGateway` (2026-12-26).
