# HANDOFF — tantra-runtime

**Date**: 2026-12-24 · Branch: `main` · Full cross-repo context: `.agents/HANDOFF.md` in the
`tantra-labs` superproject.

## Latest Batch: gap 0066 closed (unsubmitted claims), 2026-12-24

- `fd43717`: migration 026 `order_ledger.submitted` (false from the claim until the first `save`, which sets it). `replay` of an unsubmitted, unrefused row answers 409 `claim_unconfirmed` inside `order_persistence::CLAIM_LEASE` (2 min, against the stored `updated_at`); past it `release_claim` (now only deletes `submitted = FALSE` rows) takes the abandoned claim back and `claim_key` claims once more, never in a loop.
- Run: persistence `order_ledger_tests` (23), `migrations_tests`, `postgres_tests`; server `orders_restart_tests` (15), `order_ledger_restore_tests`, `retention_tests`, `orders_basket`, `approvals_restart_tests`; clippy; `make prod`. Not run on PostgreSQL.
- Accepted limits (closing record in `docs/gaps/README.md`): writer save between `record` and the venue submit; paper restart cancels an unsubmitted claim; cross-replica clock skew. Live-venue broker lookup before re-placing: gap 0053.
- Schema v22 (core plan 0008, 2026-12-24): `ec093ba` adds `TaxLot.cost_basis` to the shared-ledger buy lot; `openapi.v2.json` unchanged. Run: persistence `domain_repository_tests`, server `chat_adapters_tests`, clippy, `make prod`.
- Next: plan 0027 step 10 (runtime 0058 product type of holdings, with risk 0012 and ledger 0021) — steps 7 and 8 wait on the operator.

## Prior batch: gap 0065 closed (durable order state leftovers, wave 3c), 2026-12-23

- `32a5c0f` store: `settle` checks the ledger row first, sorts its rows and (PostgreSQL) takes every key's advisory lock up front; `claim` is one `INSERT ... WHERE NOT EXISTS (tombstone)` under the same lock. `21d9a39`: restart cancel reason, `ServeOrdersConfig::order_retention` / `AppState::order_ledger_retention`, `replay` skips rows memory already folded (`folds_before`), `ExecGateway::cancel` keeps the id map until the drain. `1666557`: approval `enqueue`/`enqueue_all` return ranks counted in the insert's transaction; basket legs checked against the order-ledger store at staging. `73594eb`: review doc fixes. tantra-ui `b729967`: `tantra serve --approval-ttl-minutes`, `--order-retention-days`.
- Run: persistence `order_ledger_tests`, `approvals_tests` on SQLite and PostgreSQL 17, `postgres_tests`; server `orders_restart_tests`, `order_ledger_restore_tests`, `retention_tests`, `orders_basket`, `approvals_restart_tests`; engine `order_ledger_retention_tests`; clippy; `make prod` (runtime, ui).
- Closing record and accepted limits: `docs/gaps/README.md` (0065). Item 20 is gap 0066 (claimed but never submitted row replayed as accepted).

## Prior batch: reconciled fills (gap 0063 closed), 2026-12-23

- `067832d` (root plan 0027 step 3 leftovers): `seed_stream` seeds each restored order's stored algo id, so fills rebuilt by reconcile after a restart carry it. Migration 023 adds `fills.source`; the execution actor stores each fill's `EventSource`, and a `reconciled_estimate` fill is logged, counted (`fill_price_estimated`) and audited as `fill_estimated` once stored or queued. Trade book for other brokers moved to gap 0053.
- Run: `fills_tests`, `oms_restore_tests`, `migrations_tests`, `positions_tests`, `decisions_tests`, `orders_tests` (SQLite); `postgres_tests`, `fills_tests`, `oms_restore_tests`, `migrations_tests` (PostgreSQL 17); engine `actors_restart_recovery_tests`, `actors_unknown_outcome_tests`, `actors_supervision_tests`; workspace clippy; `make prod`.

## Prior batch: PostgreSQL suite (gap 0060 closed), 2026-12-22

- `scripts/test-postgres.sh` (no arguments = every persistence test binary) starts a throwaway podman `postgres:17-alpine` on 127.0.0.1:55432, sets `TANTRA_TEST_DATABASE_URL`, runs the binaries one at a time and removes the container. `tests/support::test_db()` gives each test its own schema; without the variable the tests stay on in-memory SQLite.
- Fixed: decimals bound as text into PostgreSQL `numeric` columns (orders, fills, positions, decisions) now go through `numeric_param` (cast on PostgreSQL only; a shared `CAST AS NUMERIC` turned SQLite money into floats and was reverted in `7e36f3d`); `numeric` read as text; scale leaking into an error message; session token columns INT4 vs i64. Stale `1..=18` migration asserts (4 binaries had been failing on SQLite). Commits `44eac55`, `7e36f3d`, `1fcaf91`, `7090bdd`.
- Run: PostgreSQL 17.12, 25 binaries / 136 tests, twice by the agent and once on review; SQLite for each converted binary; clippy; `make check`; `make prod`. Not run: server boot with a PostgreSQL URL; gap 0064 item 4.

## Prior batch: plan 0018 phase E (operator state across replicas); plan 0018 and gap 0021 closed, 2026-12-22

- `8f3b61e`: migration 021 `trading_state_events`; every `PUT /trading-state` is applied locally and appended (also a no-op); each replica applies other replicas' events on its 5 s snapshotter tick (own origin skipped); the cursor is read at boot before the snapshot restore, so old events are not replayed; retention prunes events older than 30 days (newest kept). Review fixes `744648b`: while a replica holds its own limit halt, remote changes are deferred (newest wins) and applied once the halt lifts, so a remote halt plus resume cannot lift a breached daily-loss halt; a local PUT drops the deferred intent; pages per tick capped.
- Run: `trading_state_events_tests` (4), `migrations_tests` (4), `trading_state_replicas_tests` (9), `trading_state` (19), `retention_tests` (4), `orders_risk` (41), `risk_gate_shared` (10); clippy; `make check`; `make prod`. Not run: PostgreSQL (gap 0060, root plan 0027 step 5 next).
- Closed gap 0021 and plan 0018. Filed 0064 (limits per replica, Postgres event commit order, deferred intent in memory) and 0065 (leftovers: filled rows in memory, positions from old fills after restart, claimed key after 503, and others).

## Prior batch: plan 0018 phase D (retention, bounded gateway maps), 2026-12-22

- `c92b5a2`: `retention_pass` every 10 min expires approvals, purges decided approvals, prunes terminal `order_ledger` and live OMS rows older than 30 days, and drops finished unfilled rows (and their claimed keys) from memory; filled rows stay in memory (positions are summed from them). `ExecGateway` id maps and fill totals are dropped once an order is finished. Known limits: plan 0018 §6.
- Run: `order_ledger_retention_tests` (2), `order_ledger_closable_tests` (10), `paper_account_owner_tests` (2), `retention_tests` (4), `approvals_restart_tests` (7), `orders_restart_tests` (6), `order_ledger_restore_tests` (6), `orders_gateway` (2), `orders_risk` (41), `orders_exec` (7), `approvals_tests` (4); clippy; `make check`; `make prod`.

## Prior batch: plan 0018 phase C (durable approvals), 2026-12-22

- With `TANTRA_DATABASE_URL` and an approval queue, the `approval_queue` table is the only source of truth: pending approvals survive a restart and every replica lists, approves and rejects the same rows; only the caller that wins `decide` submits. Store failure is a 503 with nothing queued or submitted; basket staging is one transaction. Lazy expiry at `max(now - approval_ttl, IST day start)` (default 30 min; also in memory now). Commits: `bb093ef`, review fixes `d4e5ac0` (decided keys get 409 `already_decided`, decode before decide, safe TTL fallback, TTL validation). Known limits: plan 0018 §6.
- Run: `approvals_tests` (4), `approvals_restart_tests` (7), `orders_basket` (11), `orders_risk` (41), `orders_exec`, `v2_canonical`; clippy on persistence and server; `make check`; `make prod`. Not run: Postgres (gap 0060).

## Prior batch: plan 0018 phases A and B (durable idempotency keys), 2026-12-22

- With `TANTRA_DATABASE_URL`, each REST idempotency key is claimed in `order_ledger` (migration 020) before its order reaches the paper venue, and its outcome is saved before the reply. A retry after a restart, or on another replica, replays the first answer. A store failure is a 503 with nothing submitted. Rows are restored at boot (failure stops boot; open paper rows become `Cancelled`), and a 1 s writer saves later status changes. Commits: `18a6633`, `4b0dfc2`, `0cbde80`, `813eaef` (review fixes). Known limits: plan 0018 §6.
- Run: `order_ledger_tests` (6), `migrations_tests` (4), `approvals_tests` (3), `orders_restart_tests` (6), `order_ledger_restore_tests` (6), `orders_risk` (41), `orders_basket` (10), `orders_exec` (7), `v2_canonical` (5), `trading_state` (19); clippy on engine, persistence and server; `make check`; `make prod`. Not run: the Postgres side of migration 020 (gap 0060).

## Prior batch: synthetic OCO stops (gap 0031 closed), 2026-12-22

- `52724ac` (root plan 0027 step 2): after a partial target fill `SyntheticOco` cancels the old stop, then submits one for the runner (never two resting); a failed cancel or submit reports `OcoAction::StopUnprotected` and later bars and trails flush queued cancels (`stale_order_ids`) and arm the missing stop. `reconcile(ts)` uses `BrokerAdapter::open_orders` (paper venue; Zerodha live through `fetch_order_book`; provider `tantra-exec` `923eef9`): drops gone ids, cancels orphan stops, adopts a lost-ack stop, flags a vanished stop (`stop_missing`, `resolve_missing_stop`). Typed `OcoError`.
- Run: `strategy_synthetic_oco_tests` (31), `strategy_dispatch_tests` (7), `strategy_zerodha_wire_tests` (8), `backtest_backtest_paper_parity_tests` (1); clippy engine+server; `make check`; `make prod`. `Dispatcher` has no production caller; no real broker exercised.
- Filed gap 0063 (closed 2026-12-23, `067832d`).

## Prior batch: daily-loss limit, plan 0017 (gap 0059 closed), 2026-12-22

- **Engine** (`7e44fe7`): one `LossReporter` shared by all live accounts reports each committed fill's realized result to the gate; a rebuild adds up today's (IST) losses from every account's event log and only ever raises the gate. After an uncertain write the portfolio actor rebuilds at once.
- **Server** (`baa4aef`): the order route gives the gate the server clock; after a daily-loss halt an order that only closes filled, held quantity passes (`OrderLedger::closable`); one async lock per account covers check, record and submit; `/positions/close` orders are close-only, also through the approval queue; an operator halt over a limit halt becomes the operator's; the snapshotter rolls the day.
- **Live exits** (`a8fa3d6`, `c5471d3`): after a daily-loss refusal the risk actor checks the order against the broker's order book and positions (`ExitCheck`, implemented by `AccountRouter`), less every order still awaiting its ack; the router lets an order through a daily-loss halt only when it fits. `tantra-exec` `RiskGatedExecutor` does the same (`3560a60`); nothing uses it in production.
- Leftovers: gap 0062 closed 2026-12-23 (`b3ba905`, `2bc28cb`); its broker-dependent items 3 and 6 are in gap 0053. Under an operator halt or an order-to-trade halt nothing but cancels passes.
- Not run (changed paths are compiled by lint): server test binaries `orders_gateway`, `dispatch`, `route_registry`, `malformed_bodies`, `profile`, `bar_ingest`, `bootstrap`, `chat_remaining_t7_tests`, `live_execution_serve`.

## Prior batch: exact quotes and trades, 2026-12-21

- `1d46dd5` (`tantra-market` plan 0009): no f64 quote or trade conversion is left. Not run: `bar_pump`, `market_data`, `options_chain`, `portfolio_rebalance`, `portfolio_risk`, `portfolio_risk_series_http`, `portfolio_valuation`, `rest_backtest_l2`, `rest_backtest_l2_parquet`, `strategy_loop`, `ticks_tests`.

## Prior batch: gap 0058 (d) trade journal and fee entries, 2026-12-21

- **Trade journal on** (plan 0016): with `TANTRA_DATABASE_URL` set, `/trade-journal/*` is stored in SQL (migration 019) and filled from closed paper trades by `TradeJournalWriter`; without it the routes still answer 503. Fixed on the way: optional `starting_balance`, balance currency, annotations that no read returned, trade cursor.
- **Fee entries**: the portfolio journal books each fill's reported fee, never an estimate. Live adapters report zero today.
- Not run: the Postgres side of migration 019, and the server test binaries `caller_partitioning`, `auth_fail_closed`, `bootstrap`, `live_execution_serve`, `paper_orders_tests`, `route_registry` (6+ min each to build; run one at a time on an idle machine).

## Prior batch: gaps 0053, 0036, 0029, 2026-12-21

- **0036 closed** (`8edbab0`, `8734e7e`): portfolio event log (migration 018), written before each change; state and journal rebuilt from it.
- **0053 built, no broker connected** (`3ea67c5`, `4ed1588`, `2ed072c`, `35ff2aa`, `ec8341c`, `09e1d67`): `LiveExecution` + `PreparedServer::with_live_execution`, off by default. Remainder in the gap doc: broker/credentials configuration, import of existing holdings, a watched trial.
- **0029 closed**: the execution actor restores itself; the pump recovers events lost in a crash.
- **`tantra serve` fix** (`ec8341c`): its serve loop never saved trading halts nor refreshed price bands. It now uses `serve_with_shutdown`.
- Independent review done; all confirmed findings fixed except recovered-fill detail (`tantra-exec` gap 0019).
- Fixed on the way: unknown-outcome orders were marked rejected, failed fill writes were not retried, `fills.executed_at` held the insert time (rows written before `3ea67c5` keep it).
- Not verified: migrations 017/018 and the new queries on a real Postgres server; any real broker.
- Building different `-p` sets changes feature unification and recompiles everything (6-9 min): keep the set fixed.

### Next step (this repo), in suggested order

1. **0058**: (f) done, bars are `tantra_core::Bar` end to end (`tantra-market` plan 0008); quotes and trades are exact too (plan 0009). Demerger stays blocked on core `0017` + ledger `0021`; free allotments need a corporate-action path.
2. **0053** remainder, once the operator has chosen a broker.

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
