//! Integration tests for `029_group_alerts` migrations and `SqlxAlertStore`.

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use rust_decimal_macros::dec;
use tantra_runtime_persistence::migrations::{MigrationOutcome, connect_and_migrate};
use tantra_runtime_persistence::{
    AlertStore, AlertStoreError, Database, SqlxAlertStore, StoredAlertEvent, StoredAlertRule,
    StoredDigestPrefs, UpdateAlertRulePatch,
};

fn ts(sec: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_735_000_000 + sec, 0).expect("valid timestamp")
}

async fn setup_sqlite_store() -> (Database, SqlxAlertStore, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("tantra-alerts-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}", dir.join("alerts.db").display());
    connect_and_migrate(&url, false).await.unwrap();
    let db = Database::connect(&url).await.unwrap();
    let store = SqlxAlertStore::new(&db);
    (db, store, dir)
}

fn sample_rule(
    id: &str,
    owner: &str,
    workspace_id: Option<&str>,
    enabled: bool,
) -> StoredAlertRule {
    StoredAlertRule {
        id: id.to_string(),
        owner: owner.to_string(),
        workspace_id: workspace_id.map(str::to_string),
        name: format!("Rule {id}"),
        universes_json: r#"[{"kind":"index","index_id":"nifty50"}]"#.to_string(),
        condition_json: r#"{"kind":"screen_edge","screen":{"kind":"preset","preset_id":"qvm_top"},"trigger":"enter"}"#.to_string(),
        frequency: "h1".to_string(),
        delivery_json: r#"{"mode":"live","channels":[{"kind":"in_app_ws"}],"cooldown_secs":3600}"#.to_string(),
        enabled,
        snoozed_until: None,
        created_at: ts(0),
        updated_at: ts(0),
    }
}

#[tokio::test]
async fn migration_029_up_down_up_roundtrip() {
    let dir = std::env::temp_dir().join(format!("tantra-alerts-mig-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}", dir.join("mig.db").display());

    let up1 = connect_and_migrate(&url, false).await.unwrap();
    assert_eq!(up1, MigrationOutcome::Applied((1..=29).collect()));

    let down = connect_and_migrate(&url, true).await.unwrap();
    assert_eq!(down, MigrationOutcome::RolledBack(Some(29)));

    let up2 = connect_and_migrate(&url, false).await.unwrap();
    assert_eq!(up2, MigrationOutcome::Applied(vec![29]));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn rule_crud_filters_snooze_and_tenant_isolation() {
    let (_db, store, dir) = setup_sqlite_store().await;

    let r1 = sample_rule("rule-1", "alice", Some("ws-1"), true);
    let r2 = sample_rule("rule-2", "alice", Some("ws-2"), false);
    let r3 = sample_rule("rule-3", "bob", Some("ws-1"), true);

    store.create_rule(&r1).await.unwrap();
    store.create_rule(&r2).await.unwrap();
    store.create_rule(&r3).await.unwrap();

    // Owner scoping & filters.
    let alice_all = store.list_rules("alice", None, None).await.unwrap();
    assert_eq!(alice_all.len(), 2);

    let alice_ws1 = store.list_rules("alice", Some("ws-1"), None).await.unwrap();
    assert_eq!(alice_ws1, vec![r1.clone()]);

    let alice_disabled = store.list_rules("alice", None, Some(false)).await.unwrap();
    assert_eq!(alice_disabled, vec![r2.clone()]);

    // Tenant isolation: bob cannot read, update, snooze, or delete alice's rule.
    assert_eq!(store.get_rule("bob", "rule-1").await.unwrap(), None);
    assert!(!store.delete_rule("bob", "rule-1").await.unwrap());
    assert_eq!(
        store
            .snooze_rule("bob", "rule-1", Some(ts(600)), ts(10))
            .await
            .unwrap(),
        None
    );

    // Partial update.
    let updated = store
        .update_rule(
            "alice",
            "rule-1",
            &UpdateAlertRulePatch {
                name: Some("Renamed Rule".to_string()),
                workspace_id: None,
                universes_json: None,
                condition_json: None,
                frequency: Some("daily".to_string()),
                delivery_json: None,
                enabled: Some(false),
                snoozed_until: None,
                updated_at: ts(20),
            },
        )
        .await
        .unwrap()
        .expect("rule-1 exists for alice");
    assert_eq!(updated.name, "Renamed Rule");
    assert_eq!(updated.frequency, "daily");
    assert!(!updated.enabled);
    assert_eq!(updated.updated_at, ts(20));

    // Snooze & unsnooze.
    let snoozed_until = ts(100) + Duration::minutes(30);
    let snoozed = store
        .snooze_rule("alice", "rule-1", Some(snoozed_until), ts(100))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snoozed.snoozed_until, Some(snoozed_until));

    let unsnoozed = store
        .snooze_rule("alice", "rule-1", None, ts(110))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unsnoozed.snoozed_until, None);

    // Delete.
    assert!(store.delete_rule("alice", "rule-1").await.unwrap());
    assert_eq!(store.get_rule("alice", "rule-1").await.unwrap(), None);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn rule_state_snapshot_persists_and_upserts() {
    let (_db, store, dir) = setup_sqlite_store().await;

    let rule = sample_rule("rule-state-1", "alice", None, true);
    store.create_rule(&rule).await.unwrap();

    // Empty before first snapshot.
    assert!(
        store
            .load_rule_state("rule-state-1")
            .await
            .unwrap()
            .is_empty()
    );

    let snap1 = vec!["NSE:TCS".to_string(), "NSE:INFY".to_string()];
    store
        .save_rule_state("rule-state-1", &snap1, ts(10))
        .await
        .unwrap();
    assert_eq!(store.load_rule_state("rule-state-1").await.unwrap(), snap1);

    let snap2 = vec!["NSE:INFY".to_string(), "NSE:HDFCBANK".to_string()];
    store
        .save_rule_state("rule-state-1", &snap2, ts(20))
        .await
        .unwrap();
    assert_eq!(store.load_rule_state("rule-state-1").await.unwrap(), snap2);

    // Saving state for a missing rule fails with NotFound.
    let err = store
        .save_rule_state("missing-rule", &snap2, ts(30))
        .await
        .unwrap_err();
    assert!(matches!(err, AlertStoreError::NotFound(_)));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn events_and_digest_prefs_roundtrip_and_isolate_owners() {
    let (_db, store, dir) = setup_sqlite_store().await;

    let mut metrics = BTreeMap::new();
    metrics.insert("roe_pct".to_string(), dec!(24.5500));
    metrics.insert("pe".to_string(), dec!(18.25));

    let ev1 = StoredAlertEvent {
        id: "ev-1".to_string(),
        rule_id: "rule-1".to_string(),
        owner: "alice".to_string(),
        workspace_id: Some("ws-1".to_string()),
        instrument: "NSE:TCS".to_string(),
        matched_universes: vec!["nifty50".to_string()],
        trigger_kind: "enter".to_string(),
        summary: "TCS entered QVM Top".to_string(),
        metrics: metrics.clone(),
        observed_at: ts(100),
        delivered_at: None,
    };
    let ev2 = StoredAlertEvent {
        id: "ev-2".to_string(),
        rule_id: "rule-2".to_string(),
        owner: "bob".to_string(),
        workspace_id: Some("ws-1".to_string()),
        instrument: "NSE:INFY".to_string(),
        matched_universes: vec!["nifty50".to_string()],
        trigger_kind: "exit".to_string(),
        summary: "INFY exited".to_string(),
        metrics: BTreeMap::new(),
        observed_at: ts(200),
        delivered_at: Some(ts(201)),
    };

    store.record_event(&ev1).await.unwrap();
    store.record_event(&ev2).await.unwrap();

    let alice_events = store
        .list_events("alice", Some("rule-1"), Some("ws-1"), 50)
        .await
        .unwrap();
    assert_eq!(alice_events, vec![ev1.clone()]);
    assert_eq!(
        alice_events[0].metrics.get("roe_pct").unwrap().to_string(),
        "24.5500"
    );

    // Digest queue.
    store
        .enqueue_digest("dq-1", "alice", "ev-1", "hourly_digest", ts(105))
        .await
        .unwrap();
    let pending_alice = store.list_pending_digests("alice").await.unwrap();
    assert_eq!(pending_alice.len(), 1);
    assert_eq!(pending_alice[0].event, ev1);
    assert!(store.list_pending_digests("bob").await.unwrap().is_empty());

    // Digest prefs.
    assert_eq!(store.get_digest_prefs("alice").await.unwrap(), None);
    let prefs1 = StoredDigestPrefs {
        owner: "alice".to_string(),
        mode: "hourly_digest".to_string(),
        channels_json: r#"[{"kind":"in_app_ws"}]"#.to_string(),
        quiet_start_ist: Some("22:00".to_string()),
        quiet_end_ist: Some("07:00".to_string()),
        updated_at: ts(10),
    };
    store.save_digest_prefs("alice", &prefs1).await.unwrap();
    assert_eq!(store.get_digest_prefs("alice").await.unwrap(), Some(prefs1));

    let prefs2 = StoredDigestPrefs {
        owner: "alice".to_string(),
        mode: "eod_summary".to_string(),
        channels_json: r#"[{"kind":"email","address":"a@example.com"}]"#.to_string(),
        quiet_start_ist: None,
        quiet_end_ist: None,
        updated_at: ts(20),
    };
    store.save_digest_prefs("alice", &prefs2).await.unwrap();
    assert_eq!(store.get_digest_prefs("alice").await.unwrap(), Some(prefs2));
    assert_eq!(store.get_digest_prefs("bob").await.unwrap(), None);

    let _ = std::fs::remove_dir_all(&dir);
}
