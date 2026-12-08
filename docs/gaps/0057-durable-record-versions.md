# 0057 — Optimistic-concurrency versions live only in the in-process cache

**Status**: open
**Filed**: 2026-12-08 · **Kind**: deployment · **Severity**: medium
**Upstream**: `tantra-ledger` gap 0019 (`RecordVersion`, `save_order_expecting`, `save_account_expecting`)

## What's stubbed or hardcoded

- `crates/tantra-runtime-persistence/src/domain_stores.rs`: `SqlxOrderStore` / `SqlxAccountStore` implement `*_expecting` against their in-process `cache` (version kept next to each cached record, checked and written under one lock). The relational `orders` / `traders` rows have no version column, and the sync repository traits never write the database (`persist_to_db` is a separate async path).
- `SharedLedger` delegates to the in-memory repositories (process-scoped by design, gap 0006).

## Why

Two replicas (or a restart) sharing an account cannot detect lost updates: versions reset to 0 with the cache. `AGENTS.md` §5 requires restart-safe state.

## How to close it

1. Migration adding `version BIGINT NOT NULL DEFAULT 0` to `orders` and `traders` (SQLite + Postgres sets).
2. Async versioned upsert (`UPDATE ... SET version = version + 1 WHERE id = $1 AND version = $2`, zero rows affected → `ConcurrencyConflict`), called from `persist_to_db`; load versions when the cache is hydrated.
3. Move the cache behind the durable check (write-through).

**Verification**: persistence tests with two store handles on one SQLite file asserting the second stale write conflicts; `migrations_tests` updated.
