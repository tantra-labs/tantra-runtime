//! File -> SQL portfolio import (docs/gaps/0043 item 2): copies every file-backed portfolio,
//! never overwrites a row the database already holds, reports unusable files.

use chrono::Utc;
use tantra_runtime_api_rest::{FilePortfolioStore, PortfolioDocument, PortfolioRepository};
use tantra_runtime_persistence::{Database, SqlxPortfolioStore, migrate};

fn named(name: &str) -> PortfolioDocument {
    let mut doc = PortfolioDocument::default();
    doc.meta.name = name.to_owned();
    doc
}

async fn sql() -> SqlxPortfolioStore {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    SqlxPortfolioStore::new(&db)
}

#[tokio::test]
async fn imports_default_and_named_portfolios_and_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let files = FilePortfolioStore::new(dir.path());
    let now = Utc::now();
    files
        .put("alice", "default", 0, named("main"), now)
        .await
        .unwrap();
    files
        .put("alice", "pf2", 0, named("second"), now)
        .await
        .unwrap();
    files
        .put("bob", "default", 0, named("bobs"), now)
        .await
        .unwrap();
    std::fs::write(dir.path().join("notes.txt"), b"ignored").unwrap();

    let target = sql().await;
    let first = files.import_into(&target, now).await.unwrap();
    assert_eq!(
        (first.imported, first.skipped_existing),
        (3, 0),
        "{first:?}"
    );
    assert!(first.failed.is_empty(), "{first:?}");
    assert_eq!(
        target.get("alice", "pf2").await.unwrap().meta.name,
        "second"
    );
    assert_eq!(
        target.get("bob", "default").await.unwrap().meta.name,
        "bobs"
    );
    assert_eq!(target.list("alice").await.unwrap().len(), 2);

    let second = files.import_into(&target, now).await.unwrap();
    assert_eq!(
        (second.imported, second.skipped_existing),
        (0, 3),
        "{second:?}"
    );
}

#[tokio::test]
async fn never_overwrites_an_existing_sql_portfolio() {
    let dir = tempfile::tempdir().unwrap();
    let files = FilePortfolioStore::new(dir.path());
    let now = Utc::now();
    files
        .put("alice", "default", 0, named("from file"), now)
        .await
        .unwrap();
    let target = sql().await;
    target
        .put("alice", "default", 0, named("from sql"), now)
        .await
        .unwrap();

    let report = files.import_into(&target, now).await.unwrap();
    assert_eq!(
        (report.imported, report.skipped_existing),
        (0, 1),
        "{report:?}"
    );
    assert_eq!(
        target.get("alice", "default").await.unwrap().meta.name,
        "from sql"
    );
}

#[tokio::test]
async fn a_missing_directory_imports_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let files = FilePortfolioStore::new(dir.path().join("absent"));
    let report = files.import_into(&sql().await, Utc::now()).await.unwrap();
    assert_eq!(report, Default::default());
}
