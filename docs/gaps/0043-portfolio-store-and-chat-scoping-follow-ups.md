# 0043 — Portfolio store and chat-scoping follow-ups

**Status**: partial (2026-12-20). Follow-ups left when gap 0040 closed (plan 0014 Phase A). Resolved: cash ledger (plan 0015), ACP portfolio tools (2026-12-01), file → SQL import (`FilePortfolioStore::import_into`, run at boot when `TANTRA_DATABASE_URL` is set), Postgres per-caller advisory lock on portfolio creation, drop-guarded session registry release (`SessionCallers::guard`), and `/` rejection in caller ids and workspaces (`chat_scope_error`).

## What's stubbed or hardcoded

1. **Postgres path compiled, not exercised**: tests run on SQLite in-memory only (this includes the new `pg_advisory_xact_lock` in `SqlxPortfolioStore::put`, `crates/tantra-runtime-persistence/src/portfolios.rs`). The file backend's per-caller cap counts only parseable files.
2. **Decimals are TEXT on both backends** (exact value + scale round-trip), a deliberate departure from the crate's `DECIMAL(30,16)` convention.
3. **Stored documents keep no tax lots or orders**: the chat reader (`chat_portfolio.rs`) answers `PortError::unavailable` for `tax_lots`/`orders` on `portfolio:<id>/<account>` accounts and reports `lots: []` on their positions; stored `updated_at` falls back to the latest trade time or the epoch.

## How to close it

Exercise the Postgres path against a real server (manual verification), then decide whether stored lots/orders belong in `PortfolioDocument` (provider `tantra-ledger` types) or stay refused.
