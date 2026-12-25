# 0033 — Audit sink port, WAL implementation and retention (remainder of the SEBI audit ledger unification)

**Status**: partially closed 2026-12-09 (see "Done"); open items below.
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: design-flaw · **Severity**: medium
**Plan**: [0013](../plans/0013-engine-design-review-2026-11.md)

## Done (this repo)

- `sebi_audit_ledger` is owned by migration `006_audit_ledger` on both backends with one logical shape; the orphan double-entry SQLite `006` file is deleted.
- SQLite and PostgreSQL migration sets list identical logical versions (`migrations_tests::backends_share_identical_logical_migration_versions`); SQLite chat moved 6 -> 7.
- `AuditLedger` (alias `SqliteAuditLedger`) runs over either `Database`, rows are hash-chained (`prev_hash`/`row_hash`, unique `prev_hash` so the chain cannot fork) and `verify_chain()` detects edited/removed rows; `BEFORE UPDATE/DELETE` triggers raise (SQLite trigger, PostgreSQL plpgsql trigger). Tests: `audit_tests.rs`. The PostgreSQL path is written but not exercised in CI (no server).

## What's stubbed or hardcoded

- The Supervisor and actors still take `Arc<SqliteAuditLedger>` (a concrete type), because the `AuditSink` port does not exist yet in a provider crate (`crates/tantra-runtime-engine/src/actors/{supervisor,execution,risk,portfolio}.rs`).
- No implementation over the `tantra-exec` hash-chained WAL, so the runtime table and the exec WAL remain two trails.
- No backup/retention/export job and no operator chain-verification command (`AuditLedger::verify_chain` and `export_ndjson` exist as library calls only).

- The auth audit file (`auth.rs` `AuditWriter`) is not hash-chained or rotated; route it through this sink (moved from gap 0025, 2026-12-25).

## How to close it

1. Define an `AuditSink` port in `tantra-exec-core` (provider repo `tantra-exec`); switch the Supervisor/actors to `Arc<dyn AuditSink>`.
2. Implement it over the `tantra-exec` WAL as well as over `AuditLedger`.
3. Add a backup/retention/export job and a chain-verification command.

**Verification**: reconciliation test between the WAL and the table; `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, `cargo test -p tantra-runtime-persistence --profile prod`, `make prod`.

## Related

- Root gap 0023 (tamper-evident audit unification); `tantra-exec` gap 0009 (audit WAL integrity); closed runtime gap 0034 (audit write failures no longer swallowed).
- Root plan 0019 §4.2 (hook not linked into a binary).
