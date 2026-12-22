# 0018 — Order idempotency, approvals and execution maps survive a restart

**Status**: In Progress (2026-12-22): phases A to D done (§6); E next, root plan 0027 step 4 · closes gap [0021](../gaps/0021-durable-trading-state.md)
**Scope**: `tantra-runtime-persistence`, `tantra-runtime-engine` (`exec/order_ledger.rs`, `exec/paper_exchange.rs`, `runtime/approval.rs`), `tantra-runtime-server` (`orders.rs`, `state.rs`, `bootstrap.rs`, `risk_persistence.rs`)

## 0. Executive Summary & Objective

Three pieces of order state live only in process memory:

- The REST order ledger. It holds idempotency keys, the refusal for each refused key, and which caller claimed which key.
- The approval queue.
- The paper gateway's id maps.

A crash forgets every idempotency key, so a client that retries `POST /orders` can place the same order twice. Pending approvals vanish, the maps grow for the life of the process, and an operator halt on one replica is never seen by another.

The aim, whenever `TANTRA_DATABASE_URL` is set:

- The first answer to every idempotency key survives a restart.
- Pending approvals survive a restart and are decided once.
- Terminal state is pruned on a schedule.
- An operator halt or resume reaches every replica within one polling interval.

Without a database, behaviour stays as today: in-memory only, documented, and logged at start-up.

## 1. Context & Gaps Covered

Gap 0021 (its open items). Facts checked against the code on 2026-12-22:

- `OrderLedger` (`engine/src/exec/order_ledger.rs:325`):
  - Fields: `inner: Arc<Mutex<BTreeMap<String, Order>>>`, `refusals: Arc<Mutex<BTreeMap<String, ErrorDetail>>>`, `events` (ring, 4096) and `submissions: Arc<tokio::sync::Mutex<()>>`.
  - The map key is the idempotency key. `Order` (`:112`) derives only `Deserialize`.
  - Writes: `record` (`:535`), `record_refusal` (`:550`), `set_status` (`:445`), `apply_fill` (`:467`), `reject` (`:516`), `cancel` (`:674`).
  - The server re-exports it (`server/src/orders.rs:77`).
  - It is per caller: `CallerPaperAccounts::for_caller(owner)` (`engine/src/exec/paper_exchange.rs:~165`) builds a `PaperAccount { owner, orders, exec }`.
- Who owns a key, across callers: `claimed_ids: HashMap<String, String>` (`paper_exchange.rs:94`), read by `check_client_order_id` (`:176`).
- The REST flow in `post_orders` (`server/src/orders.rs:661`):
  1. Takes the key from `client_order_id`, or uses the route's order id.
  2. Runs the claim check, which returns 409.
  3. Calls `first_answer` and replays a stored row or refusal if there is one.
  4. Takes `submission_guard()` (`:722`).
  5. Runs the risk check and submits.
  6. Calls `record` (`:759`).
  - The basket and close paths do the same (`:1089`, `:1123`; refusal at `:595`).
- Persistence is optional.
  - `prepare_server` (`server/src/bootstrap.rs:488`) opens `Database` only when `TANTRA_DATABASE_URL` is set.
  - The `if let Some(db)` block (`:703-745`) migrates and wires the stores.
  - The risk-snapshot restore fails boot on error (`:735-742`, `risk_persistence.rs:35`).
- Migrations live in `persistence/migrations/{sqlite,postgres}/NNN_name.{up,down}.sql`. The latest is `019`.
- Precedent for repository ports: `TradeJournalRepository` (`persistence/src/trade_journal.rs:107`) and `ResearchDossierRepository` (`dossiers.rs:150`). Both are `Send + Sync` traits in the persistence crate, held as `Option<Arc<dyn ...>>` on `AppState`.
- `OrderStore` (table `orders`, migration 002) belongs to the live OMS (`oms_restore.rs`, used by the execution actor). It has no owner or price column and no refusal column, and the REST ledger does not use it.
- The approval store and queue:
  - `ApprovalStore` (`persistence/src/approvals.rs:105`, migration 014) is built and tested but used nowhere: `enqueue` (bounded), `get`, `list_pending`, `decide` (single decision), `expire_pending_before`, `purge_decided_before`.
  - `ApprovalQueue` (`engine/src/runtime/approval.rs:18`) is a `VecDeque` with `queued_at: Instant`. It is created by `AppState::with_approval_queue` (`server/src/state.rs:538`). Its callers are in `orders.rs` (`:697`, `:947-1047`, `:1161-1184`).
  - `cleanup_expired` has no production caller.
- The paper gateway's maps (`ExecGateway`, `paper_exchange.rs:277`):
  - `ledger_to_broker` is removed only on cancel.
  - `cum_qty` is never removed.
  - `broker_to_ledger` is rebuilt by inversion on every `drain_fills` (`:604`).
  - `last_seen_fills` and `last_seen_events` are cursors, not maps.
- Halts: the order path reads the in-process gate (`state_refusal`, `orders.rs:101`).
  - The snapshotter (`risk_persistence.rs:93`, every 5 s, `watch` stop, joined at shutdown in `bootstrap.rs:892-922`) only writes.
  - A replica reads `risk_snapshots` only at boot.
- Ephemeral by design, out of scope:
  - `strategy_loops`: a bounded FIFO.
  - `chat_sessions`: swapped to `SqlxSessionStore` when a database is set.

## 2. Component Specifications & Phases

### 2.1 Decisions

1. **Ports in the persistence crate**, following `TradeJournalRepository`, rather than in `tantra-runtime-api`; gap 0021 suggested the api crate. Both ports are `async_trait` traits with their own typed `thiserror` errors, and both are held as `Option<Arc<dyn ...>>`.
   - `OrderLedgerRepository`: `claim`, `save`, `load_since`, `prune_terminal_before`.
   - `ApprovalRepository`: implemented over `ApprovalStore`.
2. **A new table, not `orders`.**
   - Migration `020_order_ledger`: `order_ledger(ledger_id TEXT PRIMARY KEY, owner TEXT NOT NULL, order_json TEXT NOT NULL, refusal_json TEXT NULL, terminal BOOLEAN NOT NULL, created_at, updated_at)`, with an index on `(terminal, updated_at)`.
   - The key is global: one key belongs to one caller, as `claimed_ids` already enforces.
   - `Order` gains `Serialize` with its current field names. `ErrorDetail` is stored as its JSON envelope.
   - The live OMS `orders` table stays as it is.
3. **Write before submit.** Under `submission_guard`, `post_orders` and the basket and close paths do this:
   1. Write the row, accepted but not yet submitted (`claim`, an atomic insert that fails if the key exists).
   2. Submit.
   3. Write the outcome (`save`).
   4. Reply.

   A refusal is saved before the reply. A crash between submit and save leaves the claimed row, so a retry returns it rather than placing the order again. If any repository write fails, the order is refused with 503 and nothing is submitted.
4. **Later status changes** (`apply_fill`, `set_status`, `reject`, `cancel`) go through one bounded writer task per state, a `mpsc::channel(1024)`.
   - It keeps only the newest row per key (`BackpressurePolicy::CoalesceLatest`).
   - It is flushed at shutdown.
   - A dropped intermediate status never loses the idempotency answer, which was written in decision 3.
5. **Restore at boot.** In `prepare_server`, rows from the last retention window are loaded into each caller's ledger and into `claimed_ids`. A load failure fails boot, like the risk snapshot.
   - On the paper venue, whose exchange state does not survive a restart, a restored row that is not terminal becomes `Cancelled` with reason "paper venue restarted", and is saved that way.
   - Under live execution, open rows keep their stored status. The live OMS restore and broker reconciliation own their progress.
6. **The approval queue is backed by the store when a database is set.**
   - `queued_at` becomes a `DateTime<Utc>` taken from the injected clock, not an `Instant`.
   - `enqueue` writes through. Approve and reject first call `ApprovalStore::decide`, which is atomic and single-decision, and submit only if this call won the decision, so two replicas cannot both submit.
   - Pending items are restored at boot, and a load failure fails boot.
   - Pending items expire after `orders.approval_ttl` (default 30 minutes) and never carry across an IST trading day.
7. **One retention task**, `spawn_retention_task(state, interval)`, modelled on the snapshotter (`watch` stop, joined at shutdown). It runs every 10 minutes.
   - It expires pending approvals.
   - It purges decided approvals, ledger rows and live OMS terminal orders (`OrderStore::prune_terminal_before`) older than `orders.retention` (default 30 days). That window is also the idempotency window, and it is documented.
   - It prunes the same terminal rows from the in-memory ledgers.
   - It runs without a database too, then pruning memory only, so memory stays bounded either way.
8. **Bounded gateway maps.**
   - `drain_fills` removes `ledger_to_broker` and `cum_qty` entries once an order is terminal.
   - A maintained `broker_to_ledger` map replaces the inversion on every call.
9. **Operator halts across replicas.**
   - Migration `021_trading_halt_events`: `(id BIGINT/INTEGER autoincrement PK, action TEXT CHECK IN ('halt','resume'), reason TEXT, actor TEXT, created_at)`.
   - `PUT /trading-state` appends an event and applies it locally.
   - Each replica's snapshotter tick reads events after the last id it has seen and applies them through the existing audited `halt_global` and `resume_global_by` calls. Its own writes are skipped by id.
   - At boot the last id is set to the newest event after the snapshot restore, so old events are not replayed.
   - Daily-loss and order-to-trade halts stay per replica, because each replica has its own gate counters. A limit shared across replicas is filed as a new gap and not built here.

### 2.2 Phases

Each phase is one subagent and one or more commits, and ends with the gates in §4.

| Phase | Work | Files | Needs |
|---|---|---|---|
| A | Migration 020; `OrderLedgerRepository` and its SQLx implementation (`claim`, `save`, `load_since`, `prune_terminal_before`); `Serialize` on `Order`; persistence tests on SQLite (claim conflict, save and reload, prune keeps open rows) | `persistence/migrations/*/020_*`, `persistence/src/order_ledger.rs`, `persistence/src/lib.rs`, `engine/src/exec/order_ledger.rs` (derive only), `persistence/tests/order_ledger_tests.rs` | — |
| B | Wire it in: `AppState` holds the repository; claim, submit, save in `post_orders`, the basket and close paths; the coalescing writer for later status changes; restore into ledgers and `claimed_ids` at boot (paper rows that are not terminal become cancelled); 503 and no submit if a write fails | `server/src/{orders,state,bootstrap}.rs`, `engine/src/exec/{order_ledger,paper_exchange}.rs`, `server/tests/orders_restart_tests.rs` | A |
| C | Durable approvals: `ApprovalRepository` over `ApprovalStore`; `queued_at` from the clock; approve or reject decides in the store first; restore pending at boot; TTL and IST-day expiry | `persistence/src/approvals.rs`, `engine/src/runtime/approval.rs`, `server/src/{orders,state,bootstrap}.rs`, `server/tests/approvals_restart_tests.rs` | B (same files) |
| D | Retention task (approvals, ledger rows, OMS orders, in-memory ledgers); bounded gateway maps | `server/src/retention.rs`, `server/src/bootstrap.rs`, `engine/src/exec/paper_exchange.rs`, tests | B, C |
| E | Halt events across replicas: migration 021, append on `PUT /trading-state`, apply on the snapshotter tick; a test with two `AppState`s on one SQLite file | `persistence/migrations/*/021_*`, `persistence/src/halt_events.rs`, `server/src/{risk_persistence,trading_state or orders}.rs`, tests | — |

## 3. Tests

- A restart round trip at the API level. Place an order with a key, drop the state, rebuild it from the same database, and retry the key. The retry returns the same row and nothing new reaches the venue. Do the same for a refused key, which replays the same 422.
- Another caller's key after a restart still gets 409.
- A failing repository: `POST /orders` returns 503 and the venue sees nothing.
- Approvals: pending items survive a restart. With two states on one database, approving the same item succeeds once and submits once. An item past its TTL is expired.
- Retention keeps open rows and removes old terminal rows, in memory and in the store.
- Gateway maps are empty after every order is terminal.
- Halts: a halt on state A refuses orders on state B after one tick, and a resume on A lets B trade again. Old events are not replayed after a restart.
- Without a database, behaviour is unchanged. Existing tests in `orders_risk.rs`, `orders_exec.rs`, `v2_canonical.rs` and `orders_basket.rs` still pass.

## 4. Gates for each phase

- `cargo fmt --check`.
- `cargo clippy -p <changed crates> --all-targets --profile prod -- -D warnings`.
- Targeted test binaries, run one at a time:
  - `cargo test -p tantra-runtime-persistence --profile prod --test <bin>`
  - `cargo test -p tantra-runtime-server --profile prod --test <bin>`
- `make check`, then `make prod`.
- Never `make test` in this repo.
- PostgreSQL runs of the new migrations wait for an operator server (gap 0060). Name them in the HANDOFF as not run.

## 5. Out of scope

- A daily-loss limit shared across replicas: new gap, filed in phase E.
- `strategy_loops` and `chat_sessions` (§1).
- Postgres `LISTEN/NOTIFY`: polling on the existing 5-second tick is enough here.

## 6. Progress

| Phase | Commits | Notes |
|---|---|---|
| A | `18a6633` | Migration 020, `OrderLedgerRepository`, `SqlxOrderLedgerStore` |
| B | `4b0dfc2` (restore, writer), `0cbde80` (claim before submit; `post_orders` now places through `gate_and_record`), `813eaef` (review fixes) | Stored orders use an exact-decimal shape (`Order::to_stored_json`), not the lossy REST `Serialize`. The REST path is always the paper venue, so restore always cancels open rows. The writer stops last at shutdown and starts after the rows present at spawn. The store never reopens a finished row. A refusal the store cannot record is a 503 |

| C | `bb093ef`, review fixes `d4e5ac0` | Deviation from decision 6: with a database the store is the only source of truth (no in-memory mirror), so every replica lists, approves and rejects the same rows and nothing needs restoring; boot only checks that every pending row decodes. Port `ApprovalRepository` over `ApprovalStore` (plus `enqueue_all` in one transaction, `pending_count`, `get`). The request is stored as `{"request", "close_only"}`. Approve decodes first, then wins `decide`, then submits. Expiry is lazy (before enqueue, list, approve, reject) at `max(now - approval_ttl, IST day start)`; this also applies to the in-memory queue, which previously never expired. `approval_ttl` defaults to 30 minutes, validated to 1 minute..=24 hours. `GET /approvals` items gain `owner` |

| D | `c92b5a2` | `retention.rs`: `retention_pass` every 10 minutes (with or without a database) expires approvals, purges decided approvals, prunes terminal `order_ledger` rows and live OMS terminal orders older than `ORDER_LEDGER_RETENTION` (30 days, a constant; no `orders.retention` setting), and prunes memory. Deviation from decision 7: memory drops only finished rows with no fill (cancelled, rejected, expired), because `position()` and `closable()` are summed from filled rows. Approve and reject remove the item from the in-memory queue. `ExecGateway` keeps both id directions in one map and drops an order's ids and fill total once the exchange shows it finished |

Known limits of D (review, 2026-12-22):

- Rows with any fill stay in memory for the life of the process; a bounded position aggregate would be needed to drop them.
- The store prunes filled rows after 30 days. Restore at boot already loads only the last 30 days (since B), so after a restart positions from older fills are gone from the REST ledger; the paper venue loses its own positions on restart anyway.
- Memory prunes by `created_at` (the in-memory `Order` has no update time), the stores by `updated_at`, so a long-resting order can leave memory before the store.
- `ExecGateway::cancel` drops the id mapping at once (as before D), so a fill still undrained for that order is skipped.

Known limits of C (review, 2026-12-22):

- A key stays used until retention purges its decided row (phase D): re-queueing a rejected, approved or expired key is a 409 `already_decided`.
- If the order is refused after the approval was decided (e.g. the order-ledger 503 from B), the approval is consumed; the operator queues it again.
- `queue_position` falls back to 1 (or the batch size) if counting fails after the insert committed, and is approximate under concurrent enqueues.
- `approval_ttl` has no CLI flag yet.

Known limits of B (review, 2026-12-22):

- After a 503, the key stays claimed in memory, so another owner gets 409 for it until a restart. The same owner can retry.
- If the claim's INSERT commits but the driver reports an error, a retry replays a row that was never submitted. On the paper venue, the next restart cancels it.
- Restored open rows become `Cancelled` with no reason text: `Order` has no reason setter for cancels.
- Basket legs are checked against the store only when each leg is approved, not when the basket is staged.
- No test yet for two concurrent requests with the same key (one replica, or two replicas racing).
