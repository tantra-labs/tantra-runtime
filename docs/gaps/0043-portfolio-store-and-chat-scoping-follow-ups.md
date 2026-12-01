# 0043 — Portfolio store and chat-scoping follow-ups

**Status**: open (2026-11-29). Follow-ups left when gap 0040 closed (plan 0014 Phase A).

## What's stubbed or hardcoded

1. ~~**No `portfolio_cash_ledger` table**~~ — resolved by plan 0015 Phase A: `PortfolioDocument.cash_ledger` (deposits, withdrawals, dividends) persists to `portfolio_cash_ledger`, produced by the web portfolio store.
2. **No file → SQL import**: switching a deployment from the file backend to `TANTRA_DATABASE_URL` does not migrate existing `data/portfolios/*.json` documents.
3. **Per-caller portfolio cap is soft on Postgres**: two concurrent creates under READ COMMITTED can both pass the `COUNT(*)` check (SQLite serializes writers). Add a per-caller advisory lock if the cap must be hard. The file backend counts only parseable files.
4. **Postgres path compiled, not exercised**: tests run on SQLite in-memory only.
5. **Decimals are TEXT on both backends** (exact value + scale round-trip), a deliberate departure from the crate's `DECIMAL(30,16)` convention.
6. **Stored documents keep no tax lots or orders**: the chat reader (`chat_portfolio.rs`) answers `PortError::unavailable` for `tax_lots`/`orders` on `portfolio:<id>/<account>` accounts and reports `lots: []` on their positions; stored `updated_at` falls back to the latest trade time or the epoch.
7. ~~**ACP portfolio tools are refused**~~ — resolved 2026-12-01: `acp_ws_handler` binds every ACP session to its `Caller` through `CallerAcpBinder` (`tantra-agent` gap 0017 caller-binding slice), turns carry the session id, and bindings are released when the connection ends (with a backstop if `serve` is aborted).
8. **Session registry release is not drop-guarded**: `handle_chat_socket` unregisters after its loop; a cancelled future leaks one entry of the 4096-entry `SessionCallers` registry (portfolio tools then refuse new sessions once full).
9. **Caller ids are not validated against `/`**: `chat_scope_name` joins `caller/workspace`; workspaces with `/` are now refused, but a token id containing `/` can still alias another caller's scope name (the session-to-caller binding still refuses cross-caller portfolio reads).

## Why

Out of scope for plan 0014 Phase A, which unified valuation, storage, risk/impact and the caller-scoped chat reader.

## How to close it

Address the items independently; items 1 and 7 ride with plan 0014 Phase C and agent plan 0022 respectively.
