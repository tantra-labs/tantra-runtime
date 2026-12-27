# 0053 — No binary configures live execution

**Status**: partially closed (2026-12-27): `LiveExecution`, `PreparedServer::with_live_execution`, opt-in `server.live` configuration + `TANTRA_{BROKER}_{FIELD}` / `_FILE` credential wiring, and startup holdings refusal + periodic holdings comparison (`ExistingHoldingsPolicy`, `holdings_check_interval`) are implemented and tested; operator credentials/accounts/opening cash (Dhan) and watched live trial remain.
**Filed**: 2026-12-02 — follow-up to gap 0052 (closed) and root gap 0010 · **Severity**: medium
**Area**: `tantra-runtime-server` (`bootstrap.rs`), the operator binary (`tantra serve` in `tantra-ui`)

## Done

- `LiveExecution::start` (`actors/live.rs`): migrate, load correlations, check that orders restore, one `ResilientRouter` per account + `rehydrate`, rebuild portfolios, apply fills the portfolio lacks, open streams, supervisor, pumps, unknown-order resolver, day-end job. The first failure stops start-up and leaves nothing running. `shutdown` is bounded and flushes correlations.
- `AccountRouter`: an order goes only to the account in its `client_id`; an unknown account or an ambiguous broker order id is refused.
- Fills: the `fills` table is the outbox; one feeder per account sends its portfolio every fill the event log lacks.
- An order with an unknown outcome stays `PendingNew` and is looked up at the broker until found; it is never rejected automatically.
- A failed stream reopens with backoff. After a stream or execution-actor restart the queued events are applied and saved first (`ExecutionMsg::SyncFills`), then the stream is re-seeded and reconciled against the order book.
- Repeated failure of a stream, feeder or portfolio halts trading, and so does a broker fill that cannot be recorded or an order that can no longer be tracked. The halt replaces one the supervisor would lift by itself. Only an operator resumes it, and a resume while the part is still broken halts again.
- `PreparedServer::with_live_execution` runs it beside REST on one `SharedRiskEngine`. Off by default; refused without a database (a halt would not survive a restart) or with a permissive risk gate.
- Opt-in `server.live` configuration (`ServeLiveConfig`, `LiveAccountServeConfig`, `LiveBrokerKind` in `bootstrap.rs`; `LiveFile`, `LiveAccountFile` in `serve_config.rs`) resolves `TANTRA_{BROKER}_{FIELD}` with `_FILE` precedence for Zerodha, Upstox, and Angel One, constructs `LiveAccount` with `ResilientRouter` + `Metering::Preset`, and wires `PreparedServer::with_live_execution` in `prepare_server_with_database` (fail-closed on empty accounts, missing/blank credentials, or invalid `Decimal` opening cash).
- Startup holdings check & periodic comparison (`actors/live.rs`, `serve_config.rs`, `bootstrap.rs`): `ExistingHoldingsPolicy` (`Refuse` [default] / `Allow`, `server.live.existing_holdings_policy`) checks `executor.fetch_positions()` against the restored portfolio at startup and fails with `LiveStartError::UnexpectedBrokerHoldings` on unexpected non-zero holdings under `Refuse`; `holdings_check_interval` (`server.live.holdings_check_interval_secs`, default 60s) periodically compares broker positions with the portfolio snapshot, logging `tracing::warn!` and incrementing `tantra_live_holdings_mismatch_total`.

## What's missing

- Operator-only: provide live broker credentials (e.g. Dhan), accounts, and opening cash in `tantra.jsonc` (`server.live`) + `TANTRA_{BROKER}_{FIELD}` env/files.
- REST and Python orders still go to the paper account (gap 0055, item 2).
- Opening positions held at the broker before the first start are not imported: a portfolio starts from its opening cash and its own fills.
- A fill of an order the runtime cannot attribute is only logged and counted: it may be an order placed by hand on the same account. The portfolio then differs from the broker's holdings. Use a dedicated account until holdings are reconciled.
- The order book is compared only when a stream opens or reconnects. An event that a healthy stream drops silently stays unnoticed until then; add a periodic comparison.
- Fills recovered from the order book carry no fee (gap 0058). Their algo id is seeded after a restart and a derived price is stored as `reconciled_estimate` (gap 0063, closed). From gap 0063 item 3: only `tantra-exec-zerodha` implements `BrokerExecutor::fetch_trades`; implement it in `tantra-exec` for the first broker that places orders (Dhan is read-only for now), or its recovered fills stay estimates.
- Not run: any real broker. The PostgreSQL paths are gap 0060.
- From gap 0062 (closed 2026-12-23), checks that need a connected broker:
  - Positions lagging the order book: the exit check (`AccountRouter::closable`) reads the order book, then positions, and assumes the broker updates positions no later than the book. Check this for each broker connected (first: Dhan, read-only), or subtract the account's own fills until positions catch up.
  - REST route, refused remainder (`OrderLedger::closable`): a partly filled order whose remainder the venue refused counts only its filled part; if the venue fills the remainder anyway while a close is checked, the close can sell too much. Matters once REST orders reach a live venue (gap 0055).
- From gap 0066 (closed 2026-12-24): before a stale unsubmitted claim (`order_ledger.submitted = false`, older than `CLAIM_LEASE`) is re-placed, or a restored non-terminal row is trusted, on a live venue, look its client order id up at the broker: a crash between submit and the first save leaves an order the venue holds but the store does not mark submitted. The REST venue is paper today (gap 0055).

## How to close it

1. ~~Add an opt-in live section to the serve configuration that builds the chosen broker from `TANTRA_{BROKER}_{FIELD}` credentials and calls `with_live_execution`.~~ **Done (2026-12-27)**.
2. ~~Import or refuse existing broker holdings on the first start of an account, and compare holdings with the portfolio regularly.~~ **Done (2026-12-27)** (`ExistingHoldingsPolicy::{Refuse, Allow}` + `holdings_check_interval`).
3. Trial with one account and minimal quantities, watched by a person, before anything else (operator-only: Dhan credentials/accounts/opening cash).

**Verification**: `actors_live_execution_tests`, `actors_account_router_tests`, `live_execution_serve`; `make prod`.

## Related

- `tantra-exec` 0019. Gaps 0055 (REST live orders), 0026 (single composition root), 0058 (fees and demergers in the portfolio).
