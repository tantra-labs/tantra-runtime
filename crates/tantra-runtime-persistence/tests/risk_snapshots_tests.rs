mod support;
use chrono::{Duration, TimeZone, Utc};
use tantra_risk::RiskEngine;
use tantra_runtime_persistence::{
    DEFAULT_GATE_ID, Database, RiskSnapshotStore, RiskSnapshotStoreError, migrate,
};

async fn store() -> (Database, RiskSnapshotStore) {
    let db = support::test_db().await;
    migrate(&db).await.expect("migrate");
    let s = RiskSnapshotStore::new(&db);
    (db, s)
}

fn halted_snapshot(at: chrono::DateTime<Utc>) -> tantra_risk::RiskSnapshot {
    let mut engine = RiskEngine::default();
    engine.halt_global("test halt", at);
    engine.snapshot(at)
}

#[tokio::test]
async fn load_on_empty_is_none() {
    let (_db, s) = store().await;
    assert!(s.load(DEFAULT_GATE_ID).await.expect("load").is_none());
}

#[tokio::test]
async fn save_then_load_round_trips() {
    let (_db, s) = store().await;
    let at = Utc.with_ymd_and_hms(2026, 12, 3, 9, 15, 0).unwrap();
    let snap = halted_snapshot(at);
    s.save(DEFAULT_GATE_ID, &snap).await.expect("save");
    let loaded = s.load(DEFAULT_GATE_ID).await.expect("load");
    assert_eq!(loaded, Some(snap));
}

#[tokio::test]
async fn second_save_overwrites() {
    let (_db, s) = store().await;
    let t1 = Utc.with_ymd_and_hms(2026, 12, 3, 9, 15, 0).unwrap();
    let t2 = t1 + Duration::minutes(5);
    s.save(DEFAULT_GATE_ID, &halted_snapshot(t1))
        .await
        .expect("save1");
    s.save(DEFAULT_GATE_ID, &halted_snapshot(t2))
        .await
        .expect("save2");
    let loaded = s.load(DEFAULT_GATE_ID).await.expect("load").expect("some");
    assert_eq!(loaded.taken_at, t2);
}

#[tokio::test]
async fn gate_ids_are_independent() {
    let (_db, s) = store().await;
    let at = Utc.with_ymd_and_hms(2026, 12, 3, 9, 15, 0).unwrap();
    s.save("a", &halted_snapshot(at)).await.expect("save");
    assert!(s.load("a").await.expect("load a").is_some());
    assert!(s.load("b").await.expect("load b").is_none());
}

#[tokio::test]
async fn corrupted_row_yields_json_error() {
    let (db, s) = store().await;
    match &db {
        Database::Sqlite(pool) => {
            sqlx::query(
                "INSERT INTO risk_snapshots (gate_id, version, taken_at, snapshot_json) \
                 VALUES (?, 1, '2026-12-03T09:15:00Z', ?)",
            )
            .bind("bad")
            .bind("{\"bogus\":1}")
            .execute(pool)
            .await
            .expect("insert");
        }
        Database::Postgres(pool) => {
            sqlx::query(
                "INSERT INTO risk_snapshots (gate_id, version, taken_at, snapshot_json) \
                 VALUES ($1, 1, '2026-12-03T09:15:00Z', $2)",
            )
            .bind("bad")
            .bind("{\"bogus\":1}")
            .execute(pool)
            .await
            .expect("insert");
        }
    }
    let err = s.load("bad").await.unwrap_err();
    assert!(matches!(err, RiskSnapshotStoreError::Json(_)));
}
