//! Migration runner tests. These are inherently SQLite-only (file URLs, legacy SQLite schema);
//! the PostgreSQL migration lifecycle is covered by `postgres_tests.rs`.

use tantra_runtime_persistence::migrations::{MigrationOutcome, connect_and_migrate};

#[tokio::test]
async fn connect_and_migrate_applies_and_rolls_back_sqlite() {
    let dir = std::env::temp_dir().join(format!(
        "tantra-persistence-migrate-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("tantra.db");
    let url = format!("sqlite://{}", db_path.display());

    let first = connect_and_migrate(&url, false).await.unwrap();
    assert_eq!(
        first,
        MigrationOutcome::Applied((1..=26).collect::<Vec<i64>>())
    );

    let second = connect_and_migrate(&url, false).await.unwrap();
    assert_eq!(second, MigrationOutcome::Applied(vec![]));

    let rolled = connect_and_migrate(&url, true).await.unwrap();
    assert_eq!(rolled, MigrationOutcome::RolledBack(Some(26)));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn connect_and_migrate_rejects_unsupported_scheme() {
    let err = connect_and_migrate("mysql://localhost/tantra", false)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unsupported database URL scheme"));
}

#[test]
fn backends_share_identical_logical_migration_versions() {
    use tantra_runtime_persistence::migrations::embedded_versions;
    assert_eq!(embedded_versions(true), embedded_versions(false));
    assert!(embedded_versions(true).contains(&(6, "006_audit_ledger")));
}

#[tokio::test]
async fn renumbered_legacy_schema_migrations_fail_closed_with_drift_error() {
    use tantra_runtime_persistence::migrations::{MigrationError, migrate};
    use tantra_runtime_persistence::{Database, SqliteAuditLedger};

    let dir = std::env::temp_dir().join(format!("tantra-legacy-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}", dir.join("legacy.db").display());
    let db = Database::connect(&url).await.unwrap();
    let Database::Sqlite(pool) = &db else {
        unreachable!()
    };
    // Legacy layout: old numbering recorded version 6 under a different name, and the old
    // runtime-created audit table has no hash-chain columns.
    sqlx::query(
        "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, \
         applied_at TEXT NOT NULL)",
    )
    .execute(pool)
    .await
    .unwrap();
    for (v, n) in [(1, "001_traders"), (6, "006_agent_chat")] {
        sqlx::query("INSERT INTO schema_migrations VALUES ($1, $2, '2025-01-01T00:00:00Z')")
            .bind(v)
            .bind(n)
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::query("CREATE TABLE sebi_audit_ledger (id INTEGER PRIMARY KEY, event_type TEXT)")
        .execute(pool)
        .await
        .unwrap();

    let err = migrate(&db).await.unwrap_err();
    assert!(
        matches!(err, MigrationError::Drift { version: 6, .. }),
        "{err:?}"
    );
    assert!(SqliteAuditLedger::from_database(db.clone()).await.is_err());
    let _ = std::fs::remove_dir_all(&dir);
}
