//! Embedded, backend-aware SQL migration runner.
//!
//! Migration files live in `migrations/postgres/` and `migrations/sqlite/` as
//! `NNN_name.up.sql` / `NNN_name.down.sql` pairs and are compiled into the
//! binary via `include_str!`. Applied versions are tracked in a
//! `schema_migrations` table; each pending version's up SQL is applied
//! transactionally, so a failure leaves the database untouched. Both
//! [`migrate`] and [`rollback_last`] are fully idempotent.

use crate::Database;
use thiserror::Error;

/// Migration runner errors.
#[derive(Debug, Error)]
pub enum MigrationError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// An applied version carries a different name than the embedded migration with that
    /// version (migrations were renumbered). Applying on top would silently skip schema
    /// changes, so the runner fails closed.
    #[error(
        "migration drift at version {version}: database recorded '{applied}' but this build \
         embeds '{embedded}'; the database predates a migration renumbering and must be \
         upgraded manually (export, recreate from migrations, re-import) before starting"
    )]
    Drift {
        /// Drifted version number.
        version: i64,
        /// Name recorded in `schema_migrations`.
        applied: String,
        /// Name embedded in this build.
        embedded: String,
    },
}

/// Outcome returned by [`connect_and_migrate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrationOutcome {
    /// Forward migrations applied (empty when already up to date).
    Applied(Vec<i64>),
    /// Highest applied migration rolled back (`None` when none were applied).
    RolledBack(Option<i64>),
}

/// A single embedded migration version.
struct EmbeddedMigration {
    /// Monotonic version number (1-based).
    version: i64,
    /// Human-readable migration name.
    name: &'static str,
    /// Forward (up) SQL for this backend.
    up: &'static str,
    /// Rollback (down) SQL for this backend.
    down: &'static str,
}

/// PostgreSQL migration set.
const POSTGRES_MIGRATIONS: &[EmbeddedMigration] = &[
    EmbeddedMigration {
        version: 1,
        name: "001_traders",
        up: include_str!("../migrations/postgres/001_traders.up.sql"),
        down: include_str!("../migrations/postgres/001_traders.down.sql"),
    },
    EmbeddedMigration {
        version: 2,
        name: "002_orders",
        up: include_str!("../migrations/postgres/002_orders.up.sql"),
        down: include_str!("../migrations/postgres/002_orders.down.sql"),
    },
    EmbeddedMigration {
        version: 3,
        name: "003_fills",
        up: include_str!("../migrations/postgres/003_fills.up.sql"),
        down: include_str!("../migrations/postgres/003_fills.down.sql"),
    },
    EmbeddedMigration {
        version: 4,
        name: "004_decisions",
        up: include_str!("../migrations/postgres/004_decisions.up.sql"),
        down: include_str!("../migrations/postgres/004_decisions.down.sql"),
    },
    EmbeddedMigration {
        version: 5,
        name: "005_positions",
        up: include_str!("../migrations/postgres/005_positions.up.sql"),
        down: include_str!("../migrations/postgres/005_positions.down.sql"),
    },
    EmbeddedMigration {
        version: 6,
        name: "006_audit_ledger",
        up: include_str!("../migrations/postgres/006_audit_ledger.up.sql"),
        down: include_str!("../migrations/postgres/006_audit_ledger.down.sql"),
    },
    EmbeddedMigration {
        version: 7,
        name: "007_agent_chat",
        up: include_str!("../migrations/postgres/007_agent_chat.up.sql"),
        down: include_str!("../migrations/postgres/007_agent_chat.down.sql"),
    },
    EmbeddedMigration {
        version: 8,
        name: "008_portfolios",
        up: include_str!("../migrations/postgres/008_portfolios.up.sql"),
        down: include_str!("../migrations/postgres/008_portfolios.down.sql"),
    },
    EmbeddedMigration {
        version: 9,
        name: "009_research_dossiers",
        up: include_str!("../migrations/postgres/009_research_dossiers.up.sql"),
        down: include_str!("../migrations/postgres/009_research_dossiers.down.sql"),
    },
    EmbeddedMigration {
        version: 10,
        name: "010_portfolio_document_extras",
        up: include_str!("../migrations/postgres/010_portfolio_document_extras.up.sql"),
        down: include_str!("../migrations/postgres/010_portfolio_document_extras.down.sql"),
    },
    EmbeddedMigration {
        version: 11,
        name: "011_order_correlation",
        up: include_str!("../migrations/postgres/011_order_correlation.up.sql"),
        down: include_str!("../migrations/postgres/011_order_correlation.down.sql"),
    },
    EmbeddedMigration {
        version: 12,
        name: "012_risk_snapshots",
        up: include_str!("../migrations/postgres/012_risk_snapshots.up.sql"),
        down: include_str!("../migrations/postgres/012_risk_snapshots.down.sql"),
    },
    EmbeddedMigration {
        version: 13,
        name: "013_record_versions",
        up: include_str!("../migrations/postgres/013_record_versions.up.sql"),
        down: include_str!("../migrations/postgres/013_record_versions.down.sql"),
    },
    EmbeddedMigration {
        version: 14,
        name: "014_approval_queue",
        up: include_str!("../migrations/postgres/014_approval_queue.up.sql"),
        down: include_str!("../migrations/postgres/014_approval_queue.down.sql"),
    },
    EmbeddedMigration {
        version: 15,
        name: "015_jobs",
        up: include_str!("../migrations/postgres/015_jobs.up.sql"),
        down: include_str!("../migrations/postgres/015_jobs.down.sql"),
    },
    EmbeddedMigration {
        version: 16,
        name: "016_job_intent_columns",
        up: include_str!("../migrations/postgres/016_job_intent_columns.up.sql"),
        down: include_str!("../migrations/postgres/016_job_intent_columns.down.sql"),
    },
    EmbeddedMigration {
        version: 17,
        name: "017_day_end_archives",
        up: include_str!("../migrations/postgres/017_day_end_archives.up.sql"),
        down: include_str!("../migrations/postgres/017_day_end_archives.down.sql"),
    },
    EmbeddedMigration {
        version: 18,
        name: "018_portfolio_events",
        up: include_str!("../migrations/postgres/018_portfolio_events.up.sql"),
        down: include_str!("../migrations/postgres/018_portfolio_events.down.sql"),
    },
    EmbeddedMigration {
        version: 19,
        name: "019_trade_journal",
        up: include_str!("../migrations/postgres/019_trade_journal.up.sql"),
        down: include_str!("../migrations/postgres/019_trade_journal.down.sql"),
    },
    EmbeddedMigration {
        version: 20,
        name: "020_order_ledger",
        up: include_str!("../migrations/postgres/020_order_ledger.up.sql"),
        down: include_str!("../migrations/postgres/020_order_ledger.down.sql"),
    },
    EmbeddedMigration {
        version: 21,
        name: "021_trading_state_events",
        up: include_str!("../migrations/postgres/021_trading_state_events.up.sql"),
        down: include_str!("../migrations/postgres/021_trading_state_events.down.sql"),
    },
    EmbeddedMigration {
        version: 22,
        name: "022_portfolio_events_applied_at",
        up: include_str!("../migrations/postgres/022_portfolio_events_applied_at.up.sql"),
        down: include_str!("../migrations/postgres/022_portfolio_events_applied_at.down.sql"),
    },
    EmbeddedMigration {
        version: 23,
        name: "023_fills_source",
        up: include_str!("../migrations/postgres/023_fills_source.up.sql"),
        down: include_str!("../migrations/postgres/023_fills_source.down.sql"),
    },
    EmbeddedMigration {
        version: 24,
        name: "024_order_ledger_positions",
        up: include_str!("../migrations/postgres/024_order_ledger_positions.up.sql"),
        down: include_str!("../migrations/postgres/024_order_ledger_positions.down.sql"),
    },
    EmbeddedMigration {
        version: 25,
        name: "025_order_ledger_settled_keys",
        up: include_str!("../migrations/postgres/025_order_ledger_settled_keys.up.sql"),
        down: include_str!("../migrations/postgres/025_order_ledger_settled_keys.down.sql"),
    },
    EmbeddedMigration {
        version: 26,
        name: "026_order_ledger_submitted",
        up: include_str!("../migrations/postgres/026_order_ledger_submitted.up.sql"),
        down: include_str!("../migrations/postgres/026_order_ledger_submitted.down.sql"),
    },
    EmbeddedMigration {
        version: 27,
        name: "027_fills_product",
        up: include_str!("../migrations/postgres/027_fills_product.up.sql"),
        down: include_str!("../migrations/postgres/027_fills_product.down.sql"),
    },
    EmbeddedMigration {
        version: 28,
        name: "028_paper_fills",
        up: include_str!("../migrations/postgres/028_paper_fills.up.sql"),
        down: include_str!("../migrations/postgres/028_paper_fills.down.sql"),
    },
    EmbeddedMigration {
        version: 29,
        name: "029_group_alerts",
        up: include_str!("../migrations/postgres/029_group_alerts.up.sql"),
        down: include_str!("../migrations/postgres/029_group_alerts.down.sql"),
    },
    EmbeddedMigration {
        version: 30,
        name: "030_session_lease_and_rate_limits",
        up: include_str!("../migrations/postgres/030_session_lease_and_rate_limits.up.sql"),
        down: include_str!("../migrations/postgres/030_session_lease_and_rate_limits.down.sql"),
    },
    EmbeddedMigration {
        version: 31,
        name: "031_oms_pending_flags",
        up: include_str!("../migrations/postgres/031_oms_pending_flags.up.sql"),
        down: include_str!("../migrations/postgres/031_oms_pending_flags.down.sql"),
    },
];

/// SQLite migration set. Versions and names are identical to the PostgreSQL set (asserted by
/// `migrations_tests`), so `schema_migrations` agree across backends.
const SQLITE_MIGRATIONS: &[EmbeddedMigration] = &[
    EmbeddedMigration {
        version: 1,
        name: "001_traders",
        up: include_str!("../migrations/sqlite/001_traders.up.sql"),
        down: include_str!("../migrations/sqlite/001_traders.down.sql"),
    },
    EmbeddedMigration {
        version: 2,
        name: "002_orders",
        up: include_str!("../migrations/sqlite/002_orders.up.sql"),
        down: include_str!("../migrations/sqlite/002_orders.down.sql"),
    },
    EmbeddedMigration {
        version: 3,
        name: "003_fills",
        up: include_str!("../migrations/sqlite/003_fills.up.sql"),
        down: include_str!("../migrations/sqlite/003_fills.down.sql"),
    },
    EmbeddedMigration {
        version: 4,
        name: "004_decisions",
        up: include_str!("../migrations/sqlite/004_decisions.up.sql"),
        down: include_str!("../migrations/sqlite/004_decisions.down.sql"),
    },
    EmbeddedMigration {
        version: 5,
        name: "005_positions",
        up: include_str!("../migrations/sqlite/005_positions.up.sql"),
        down: include_str!("../migrations/sqlite/005_positions.down.sql"),
    },
    EmbeddedMigration {
        version: 6,
        name: "006_audit_ledger",
        up: include_str!("../migrations/sqlite/006_audit_ledger.up.sql"),
        down: include_str!("../migrations/sqlite/006_audit_ledger.down.sql"),
    },
    EmbeddedMigration {
        version: 7,
        name: "007_agent_chat",
        up: include_str!("../migrations/sqlite/007_agent_chat.up.sql"),
        down: include_str!("../migrations/sqlite/007_agent_chat.down.sql"),
    },
    EmbeddedMigration {
        version: 8,
        name: "008_portfolios",
        up: include_str!("../migrations/sqlite/008_portfolios.up.sql"),
        down: include_str!("../migrations/sqlite/008_portfolios.down.sql"),
    },
    EmbeddedMigration {
        version: 9,
        name: "009_research_dossiers",
        up: include_str!("../migrations/sqlite/009_research_dossiers.up.sql"),
        down: include_str!("../migrations/sqlite/009_research_dossiers.down.sql"),
    },
    EmbeddedMigration {
        version: 10,
        name: "010_portfolio_document_extras",
        up: include_str!("../migrations/sqlite/010_portfolio_document_extras.up.sql"),
        down: include_str!("../migrations/sqlite/010_portfolio_document_extras.down.sql"),
    },
    EmbeddedMigration {
        version: 11,
        name: "011_order_correlation",
        up: include_str!("../migrations/sqlite/011_order_correlation.up.sql"),
        down: include_str!("../migrations/sqlite/011_order_correlation.down.sql"),
    },
    EmbeddedMigration {
        version: 12,
        name: "012_risk_snapshots",
        up: include_str!("../migrations/sqlite/012_risk_snapshots.up.sql"),
        down: include_str!("../migrations/sqlite/012_risk_snapshots.down.sql"),
    },
    EmbeddedMigration {
        version: 13,
        name: "013_record_versions",
        up: include_str!("../migrations/sqlite/013_record_versions.up.sql"),
        down: include_str!("../migrations/sqlite/013_record_versions.down.sql"),
    },
    EmbeddedMigration {
        version: 14,
        name: "014_approval_queue",
        up: include_str!("../migrations/sqlite/014_approval_queue.up.sql"),
        down: include_str!("../migrations/sqlite/014_approval_queue.down.sql"),
    },
    EmbeddedMigration {
        version: 15,
        name: "015_jobs",
        up: include_str!("../migrations/sqlite/015_jobs.up.sql"),
        down: include_str!("../migrations/sqlite/015_jobs.down.sql"),
    },
    EmbeddedMigration {
        version: 16,
        name: "016_job_intent_columns",
        up: include_str!("../migrations/sqlite/016_job_intent_columns.up.sql"),
        down: include_str!("../migrations/sqlite/016_job_intent_columns.down.sql"),
    },
    EmbeddedMigration {
        version: 17,
        name: "017_day_end_archives",
        up: include_str!("../migrations/sqlite/017_day_end_archives.up.sql"),
        down: include_str!("../migrations/sqlite/017_day_end_archives.down.sql"),
    },
    EmbeddedMigration {
        version: 18,
        name: "018_portfolio_events",
        up: include_str!("../migrations/sqlite/018_portfolio_events.up.sql"),
        down: include_str!("../migrations/sqlite/018_portfolio_events.down.sql"),
    },
    EmbeddedMigration {
        version: 19,
        name: "019_trade_journal",
        up: include_str!("../migrations/sqlite/019_trade_journal.up.sql"),
        down: include_str!("../migrations/sqlite/019_trade_journal.down.sql"),
    },
    EmbeddedMigration {
        version: 20,
        name: "020_order_ledger",
        up: include_str!("../migrations/sqlite/020_order_ledger.up.sql"),
        down: include_str!("../migrations/sqlite/020_order_ledger.down.sql"),
    },
    EmbeddedMigration {
        version: 21,
        name: "021_trading_state_events",
        up: include_str!("../migrations/sqlite/021_trading_state_events.up.sql"),
        down: include_str!("../migrations/sqlite/021_trading_state_events.down.sql"),
    },
    EmbeddedMigration {
        version: 22,
        name: "022_portfolio_events_applied_at",
        up: include_str!("../migrations/sqlite/022_portfolio_events_applied_at.up.sql"),
        down: include_str!("../migrations/sqlite/022_portfolio_events_applied_at.down.sql"),
    },
    EmbeddedMigration {
        version: 23,
        name: "023_fills_source",
        up: include_str!("../migrations/sqlite/023_fills_source.up.sql"),
        down: include_str!("../migrations/sqlite/023_fills_source.down.sql"),
    },
    EmbeddedMigration {
        version: 24,
        name: "024_order_ledger_positions",
        up: include_str!("../migrations/sqlite/024_order_ledger_positions.up.sql"),
        down: include_str!("../migrations/sqlite/024_order_ledger_positions.down.sql"),
    },
    EmbeddedMigration {
        version: 25,
        name: "025_order_ledger_settled_keys",
        up: include_str!("../migrations/sqlite/025_order_ledger_settled_keys.up.sql"),
        down: include_str!("../migrations/sqlite/025_order_ledger_settled_keys.down.sql"),
    },
    EmbeddedMigration {
        version: 26,
        name: "026_order_ledger_submitted",
        up: include_str!("../migrations/sqlite/026_order_ledger_submitted.up.sql"),
        down: include_str!("../migrations/sqlite/026_order_ledger_submitted.down.sql"),
    },
    EmbeddedMigration {
        version: 27,
        name: "027_fills_product",
        up: include_str!("../migrations/sqlite/027_fills_product.up.sql"),
        down: include_str!("../migrations/sqlite/027_fills_product.down.sql"),
    },
    EmbeddedMigration {
        version: 28,
        name: "028_paper_fills",
        up: include_str!("../migrations/sqlite/028_paper_fills.up.sql"),
        down: include_str!("../migrations/sqlite/028_paper_fills.down.sql"),
    },
    EmbeddedMigration {
        version: 29,
        name: "029_group_alerts",
        up: include_str!("../migrations/sqlite/029_group_alerts.up.sql"),
        down: include_str!("../migrations/sqlite/029_group_alerts.down.sql"),
    },
    EmbeddedMigration {
        version: 30,
        name: "030_session_lease_and_rate_limits",
        up: include_str!("../migrations/sqlite/030_session_lease_and_rate_limits.up.sql"),
        down: include_str!("../migrations/sqlite/030_session_lease_and_rate_limits.down.sql"),
    },
    EmbeddedMigration {
        version: 31,
        name: "031_oms_pending_flags",
        up: include_str!("../migrations/sqlite/031_oms_pending_flags.up.sql"),
        down: include_str!("../migrations/sqlite/031_oms_pending_flags.down.sql"),
    },
];

/// `(version, name)` of every embedded migration for one backend, ascending.
///
/// Both backends must list the same logical versions (asserted by `migrations_tests`).
pub fn embedded_versions(sqlite: bool) -> Vec<(i64, &'static str)> {
    let set = if sqlite {
        SQLITE_MIGRATIONS
    } else {
        POSTGRES_MIGRATIONS
    };
    set.iter().map(|m| (m.version, m.name)).collect()
}

/// Select the migration set matching the database backend.
fn migrations_for(db: &Database) -> &'static [EmbeddedMigration] {
    match db {
        Database::Postgres(_) => POSTGRES_MIGRATIONS,
        Database::Sqlite(_) => SQLITE_MIGRATIONS,
    }
}

/// Ensure the `schema_migrations` tracking table exists.
async fn ensure_schema_migrations(db: &Database) -> Result<(), MigrationError> {
    crate::with_executor!(db, |ex| {
        let sql = match db {
            Database::Postgres(_) => {
                "CREATE TABLE IF NOT EXISTS schema_migrations (
                    version BIGINT PRIMARY KEY,
                    name TEXT NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL
                )"
            }
            Database::Sqlite(_) => {
                "CREATE TABLE IF NOT EXISTS schema_migrations (
                    version INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    applied_at TEXT NOT NULL
                )"
            }
        };
        sqlx::query(sql).execute(ex).await.map(|_| ())
    })
    .map_err(Into::into)
}

/// Return all currently applied versions in ascending order.
async fn applied_versions(db: &Database) -> Result<Vec<i64>, MigrationError> {
    let rows: Vec<(i64, String)> = crate::with_executor!(db, |ex| {
        sqlx::query_as::<_, (i64, String)>(
            "SELECT version, name FROM schema_migrations ORDER BY version ASC",
        )
        .fetch_all(ex)
        .await
    })?;
    let embedded = migrations_for(db);
    for (version, name) in &rows {
        if let Some(m) = embedded.iter().find(|m| m.version == *version)
            && m.name != name
        {
            return Err(MigrationError::Drift {
                version: *version,
                applied: name.clone(),
                embedded: m.name.to_string(),
            });
        }
    }
    Ok(rows.into_iter().map(|(v, _)| v).collect())
}

/// Apply every pending migration version in order.
///
/// Returns the versions applied by this call (empty when already
/// up-to-date), making repeated invocations fully idempotent.
pub async fn migrate(db: &Database) -> Result<Vec<i64>, MigrationError> {
    ensure_schema_migrations(db).await?;
    let applied = applied_versions(db).await?;
    let mut newly_applied = Vec::new();
    for m in migrations_for(db) {
        if applied.contains(&m.version) {
            continue;
        }
        apply_one(db, m).await?;
        tracing::info!(version = m.version, name = m.name, "applied migration");
        newly_applied.push(m.version);
    }
    Ok(newly_applied)
}

/// Apply a single migration's up SQL inside a transaction.
async fn apply_one(db: &Database, m: &EmbeddedMigration) -> Result<(), MigrationError> {
    let now = chrono::Utc::now();
    crate::with_executor!(db, |ex| {
        let mut tx = ex.begin().await?;
        // Through the trait: `RawSql::execute` returns a future that callers cannot prove `Send`.
        sqlx::Executor::execute(&mut *tx, sqlx::raw_sql(m.up)).await?;
        sqlx::query(
            "INSERT INTO schema_migrations (version, name, applied_at) VALUES ($1, $2, $3)",
        )
        .bind(m.version)
        .bind(m.name)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok::<(), sqlx::Error>(())
    })
    .map_err(Into::into)
}

/// Roll back the highest applied migration version using its down SQL.
///
/// Returns the rolled-back version, or `None` when there is nothing to roll
/// back. Idempotent: repeated calls walk the applied versions backwards.
pub async fn rollback_last(db: &Database) -> Result<Option<i64>, MigrationError> {
    ensure_schema_migrations(db).await?;
    let last: Option<i64> = crate::with_executor!(db, |ex| {
        sqlx::query_scalar::<_, i64>(
            "SELECT version FROM schema_migrations ORDER BY version DESC LIMIT 1",
        )
        .fetch_optional(ex)
        .await
    })
    .map_err(MigrationError::from)?;
    let Some(version) = last else {
        return Ok(None);
    };
    let m = migrations_for(db)
        .iter()
        .find(|m| m.version == version)
        .ok_or_else(|| {
            MigrationError::Database(sqlx::Error::Configuration(
                format!("no embedded migration found for applied version {version}").into(),
            ))
        })?;
    crate::with_executor!(db, |ex| {
        let mut tx = ex.begin().await?;
        sqlx::raw_sql(m.down).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM schema_migrations WHERE version = $1")
            .bind(version)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok::<(), sqlx::Error>(())
    })
    .map_err(MigrationError::from)?;
    tracing::info!(version, name = m.name, "rolled back migration");
    Ok(Some(version))
}

/// Connect to `database_url` and either apply pending migrations or roll back
/// the most recent migration when `rollback` is `true`.
pub async fn connect_and_migrate(
    database_url: &str,
    rollback: bool,
) -> Result<MigrationOutcome, MigrationError> {
    let db = Database::connect(database_url).await?;
    if rollback {
        Ok(MigrationOutcome::RolledBack(rollback_last(&db).await?))
    } else {
        Ok(MigrationOutcome::Applied(migrate(&db).await?))
    }
}
