//! Trading-state event log: append, ordered paging, latest id, retention, state CHECK.

use chrono::{DateTime, Duration, TimeZone, Utc};
use tantra_runtime_persistence::{
    Database, SqlxTradingStateEventStore, TradingStateEventRepository, migrate,
};

async fn store() -> SqlxTradingStateEventStore {
    let dir = std::env::temp_dir().join(format!("tantra-tse-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    SqlxTradingStateEventStore::new(&db)
}

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 5, 4, 0, 0).unwrap()
}

#[tokio::test]
async fn latest_id_is_zero_when_empty() {
    assert_eq!(store().await.latest_id().await.unwrap(), 0);
}

#[tokio::test]
async fn append_then_after_orders_and_limits() {
    let s = store().await;
    s.append("halted", Some("why"), Some("tok"), "r1", t0())
        .await
        .unwrap();
    s.append("reducing", None, None, "r2", t0()).await.unwrap();
    s.append("active", None, None, "r1", t0()).await.unwrap();
    let all = s.after(0, 100).await.unwrap();
    assert_eq!(
        all.iter().map(|e| e.state.as_str()).collect::<Vec<_>>(),
        ["halted", "reducing", "active"]
    );
    assert_eq!(all[0].reason.as_deref(), Some("why"));
    assert_eq!(all[0].actor.as_deref(), Some("tok"));
    assert_eq!(all[1].origin, "r2");
    assert_eq!(all[0].created_at, t0());
    assert_eq!(s.after(0, 2).await.unwrap().len(), 2);
    let tail = s.after(all[0].id, 100).await.unwrap();
    assert_eq!(tail.len(), 2);
    assert_eq!(s.latest_id().await.unwrap(), all[2].id);
}

#[tokio::test]
async fn prune_keeps_the_newest_row() {
    let s = store().await;
    s.append("halted", None, None, "r", t0()).await.unwrap();
    s.append("active", None, None, "r", t0()).await.unwrap();
    let removed = s.prune_before(t0() + Duration::days(1)).await.unwrap();
    assert_eq!(removed, 1);
    let left = s.after(0, 10).await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].state, "active");
    assert_eq!(s.prune_before(t0() + Duration::days(2)).await.unwrap(), 0);
}

#[tokio::test]
async fn unknown_state_is_rejected() {
    let s = store().await;
    assert!(s.append("paused", None, None, "r", t0()).await.is_err());
    assert_eq!(s.latest_id().await.unwrap(), 0);
}
