//! Research dossier store tests (plan 0014 B1, gap 0041) on in-memory SQLite.
//! The per-caller cap (`MAX_DOSSIERS_PER_USER`) is not tested: reaching it needs 500 inserts.

use chrono::{DateTime, TimeZone, Utc};
use serde_json::json;
use tantra_research::{DossierId, ResearchDossier, VerificationStatus};
use tantra_runtime_persistence::{
    Database, DossierError, DossierServerCheck, MAX_DOSSIER_JSON_BYTES, ResearchDossierRepository,
    SqlxDossierStore, StoredDossier, migrate,
};
use uuid::Uuid;

async fn store() -> SqlxDossierStore {
    let db = Database::connect("sqlite::memory:").await.expect("connect");
    migrate(&db).await.expect("migrate");
    SqlxDossierStore::new(&db)
}

fn at(sec: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 27, 10, 0, sec).unwrap()
}

fn stored(summary: &str, unverifiable: Vec<String>, sec: u32) -> StoredDossier {
    let dossier: ResearchDossier = serde_json::from_value(json!({
        "dossier_id": Uuid::new_v4(),
        "use_case": "custom_research",
        "question": "q",
        "summary": summary,
        "receipt": {
            "receipt_id": Uuid::new_v4(),
            "as_of_ist": "2026-11-27T15:30:00+05:30",
            "fee_schedule_id": "nse-equity-2026",
            "status": "verified",
            "backtest_run_ids": ["run-1"]
        }
    }))
    .expect("dossier");
    StoredDossier {
        dossier,
        check: DossierServerCheck {
            status: VerificationStatus::Verified,
            checked: vec!["run-1".into()],
            unverifiable,
        },
        created_at: at(sec),
    }
}

#[tokio::test]
async fn round_trip_and_duplicate() {
    let s = store().await;
    let d = stored("s", vec![], 1);
    let id = d.dossier.dossier_id();
    s.insert("alice", &d).await.unwrap();
    assert_eq!(s.get("alice", id).await.unwrap(), Some(d.clone()));
    assert!(matches!(
        s.insert("alice", &d).await,
        Err(DossierError::AlreadyExists(i)) if i == id
    ));
}

#[tokio::test]
async fn other_caller_sees_nothing() {
    let s = store().await;
    let d = stored("s", vec![], 1);
    let id = d.dossier.dossier_id();
    s.insert("alice", &d).await.unwrap();
    assert_eq!(s.get("bob", id).await.unwrap(), None);
    assert!(s.list("bob", 10).await.unwrap().is_empty());
    assert_eq!(
        s.get("alice", DossierId(Uuid::new_v4())).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn list_newest_first_and_clamped() {
    let s = store().await;
    let ids: Vec<DossierId> = {
        let mut v = vec![];
        for sec in 1..=3 {
            let d = stored("s", vec![], sec);
            v.push(d.dossier.dossier_id());
            s.insert("alice", &d).await.unwrap();
        }
        v
    };
    let all = s.list("alice", 10).await.unwrap();
    let got: Vec<DossierId> = all.iter().map(|m| m.dossier_id).collect();
    assert_eq!(got, vec![ids[2], ids[1], ids[0]]);
    assert_eq!(all[0].question, "q");
    assert_eq!(s.list("alice", 0).await.unwrap().len(), 1);
    assert_eq!(s.list("alice", 2).await.unwrap().len(), 2);
}

#[tokio::test]
async fn invalid_user_id_rejected() {
    let s = store().await;
    let d = stored("s", vec![], 1);
    let id = d.dossier.dossier_id();
    assert!(matches!(
        s.insert("bad id!", &d).await,
        Err(DossierError::InvalidUserId)
    ));
    assert!(matches!(
        s.get("", id).await,
        Err(DossierError::InvalidUserId)
    ));
    assert!(matches!(
        s.list("a/b", 5).await,
        Err(DossierError::InvalidUserId)
    ));
}

#[tokio::test]
async fn oversize_rejected() {
    let s = store().await;
    let d = stored(&"x".repeat(MAX_DOSSIER_JSON_BYTES + 1), vec![], 1);
    assert!(matches!(
        s.insert("alice", &d).await,
        Err(DossierError::TooLarge { .. })
    ));
}

#[tokio::test]
async fn update_check_replaces_status_and_check_and_is_caller_scoped() {
    let s = store().await;
    let d = stored("s", vec![], 1);
    let id = d.dossier.dossier_id();
    s.insert("alice", &d).await.unwrap();
    let new_check = DossierServerCheck {
        status: VerificationStatus::PartialUnavailable,
        checked: vec![],
        unverifiable: vec!["run-1".into()],
    };
    let updated = s.update_check("alice", id, &new_check).await.unwrap();
    assert_eq!(updated.as_ref().map(|u| &u.check), Some(&new_check));
    let got = s.get("alice", id).await.unwrap().unwrap();
    assert_eq!(got.check, new_check);
    assert_eq!(got.dossier, d.dossier);
    let meta = s.list("alice", 10).await.unwrap();
    assert_eq!(
        meta[0].server_status,
        VerificationStatus::PartialUnavailable
    );
    assert_eq!(s.update_check("bob", id, &new_check).await.unwrap(), None);
    assert_eq!(s.get("alice", id).await.unwrap().unwrap().check, new_check);
    assert_eq!(
        s.update_check("alice", DossierId(Uuid::new_v4()), &new_check)
            .await
            .unwrap(),
        None
    );
}
