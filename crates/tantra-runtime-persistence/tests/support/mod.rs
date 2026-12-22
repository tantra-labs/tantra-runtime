//! Shared test-database helpers.
//!
//! With `TANTRA_TEST_DATABASE_URL` set to a `postgres://` URL every call gets its own
//! fresh schema (via `search_path`) on that server; otherwise tests run on SQLite.
#![allow(dead_code)]

use std::sync::Once;
use tantra_runtime_persistence::Database;

pub const ENV_URL: &str = "TANTRA_TEST_DATABASE_URL";

pub fn postgres_url() -> Option<String> {
    std::env::var(ENV_URL)
        .ok()
        .filter(|u| u.starts_with("postgres://") || u.starts_with("postgresql://"))
}

fn announce_sqlite() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| eprintln!("support: {ENV_URL} not set; running on SQLite"));
}

/// Create a fresh schema and return a URL whose connections use it as `search_path`.
async fn fresh_schema_url(base: &str) -> String {
    let schema = format!("t_{}", uuid::Uuid::new_v4().simple());
    let admin = Database::connect(base).await.expect("connect postgres");
    let Database::Postgres(pool) = &admin else {
        panic!("{ENV_URL} must be a postgres URL");
    };
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(pool)
        .await
        .expect("create schema");
    let sep = if base.contains('?') { '&' } else { '?' };
    format!("{base}{sep}options=-c%20search_path%3D{schema}")
}

/// A fresh, unmigrated database (isolated schema on PostgreSQL, in-memory on SQLite).
pub async fn test_db() -> Database {
    match postgres_url() {
        Some(base) => {
            let url = fresh_schema_url(&base).await;
            Database::connect(&url).await.expect("connect postgres")
        }
        None => {
            announce_sqlite();
            Database::connect("sqlite::memory:")
                .await
                .expect("connect sqlite::memory:")
        }
    }
}

/// A fresh, unmigrated database plus a URL that reconnects to the same data (restart tests).
pub async fn shared_test_db() -> (Database, String) {
    let url = match postgres_url() {
        Some(base) => fresh_schema_url(&base).await,
        None => {
            announce_sqlite();
            let dir = std::env::temp_dir().join(format!("tantra-test-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).expect("temp dir");
            format!("sqlite://{}?mode=rwc", dir.join("t.db").display())
        }
    };
    let db = Database::connect(&url).await.expect("connect");
    (db, url)
}
