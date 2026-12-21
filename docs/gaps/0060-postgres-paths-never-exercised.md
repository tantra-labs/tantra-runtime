# 0060 — No PostgreSQL code path has run against a real server

**Status**: open (2026-12-21) · **Severity**: high before any deployment that uses PostgreSQL
**Area**: `tantra-runtime-persistence` (migrations 001–019 and every store)

## What's stubbed or hardcoded

All persistence tests run on in-memory SQLite. The PostgreSQL branches are compiled only: all migrations, `pg_advisory_xact_lock` in `SqlxPortfolioStore::put`, the outbox query, `DayEndArchiveStore`, `SqlxTradeJournalStore`, the risk snapshots and the portfolio event log. The same note was repeated in gaps 0043, 0053 and 0058; this gap replaces those notes.

## How to close it

1. An opt-in suite that reads `TANTRA_TEST_DATABASE_URL`, runs the migrations in an empty schema and repeats the store tests. It must print that it was skipped when the variable is missing.
2. A CI job with a PostgreSQL service container (root gap 0024).
3. One recorded run: server version, migrations applied, tests passed.

**Verification**: the suite passes on a real server, twice in a row on the same database.
