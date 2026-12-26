//! Plan 0014 slice B3 (gap 0041): `RuntimeDossierSink` over the caller-scoped dossier store.

use std::sync::{Arc, OnceLock};

use serde_json::{Value, json};
use tantra_agent_core::{DossierSinkError, DossierSinkPort, SessionId};
use tantra_research::{ResearchDossier, VerificationStatus};
use tantra_runtime_server::AppState;
use tantra_runtime_server::chat_portfolio::SessionCallers;
use tantra_runtime_server::dossier_sink::RuntimeDossierSink;

fn dossier(n: u128, receipt_extra: Value) -> ResearchDossier {
    let mut receipt = json!({
        "receipt_id": format!("00000000-0000-4000-8000-{:012}", n + 1000),
        "as_of_ist": "2026-11-27T15:30:00+05:30",
        "fee_schedule_id": "nse-equity-2026",
        "status": "verified"
    });
    if let Some(extra) = receipt_extra.as_object() {
        for (k, v) in extra {
            receipt[k] = v.clone();
        }
    }
    let v = json!({
        "dossier_id": format!("00000000-0000-4000-8000-{n:012}"),
        "use_case": "custom_research",
        "question": "q",
        "summary": "s",
        "receipt": receipt
    });
    serde_json::from_value(v).unwrap()
}

async fn setup(
    dir: &tempfile::TempDir,
) -> (
    Arc<AppState>,
    Arc<SessionCallers>,
    RuntimeDossierSink,
    SessionId,
) {
    let state = Arc::new(AppState::default().with_dossiers_dir(dir.path()));
    let callers = Arc::new(SessionCallers::new());
    let s = SessionId::new();
    callers.register(s, "alice").await;
    let sink = RuntimeDossierSink::for_state(&state, callers.clone());
    (state, callers, sink, s)
}

#[tokio::test]
async fn publish_stores_for_session_caller_and_broadcasts() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _callers, sink, s) = setup(&dir).await;
    let mut rx = state.dossier_events.subscribe();
    let out = sink
        .publish_dossier(Some(s), dossier(1, json!({"data_ref_ids": ["r1"]})), &[])
        .await
        .unwrap();
    assert_eq!(out.claimed_status, VerificationStatus::Verified);
    assert_eq!(out.effective_status, VerificationStatus::PartialUnavailable);
    let store = state.dossiers.as_ref().unwrap();
    assert_eq!(store.list("alice", 10).await.unwrap().len(), 1);
    assert_eq!(store.list("bob", 10).await.unwrap().len(), 0);
    let ev = rx.recv().await.unwrap();
    assert_eq!(ev.owner, "alice");
}

#[tokio::test]
async fn publish_without_bound_session_is_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let (_state, _callers, sink, _s) = setup(&dir).await;
    let d = dossier(2, json!({"data_ref_ids": ["r1"]}));
    assert!(matches!(
        sink.publish_dossier(None, d.clone(), &[]).await,
        Err(DossierSinkError::Invalid(_))
    ));
    assert!(matches!(
        sink.publish_dossier(Some(SessionId::new()), d, &[]).await,
        Err(DossierSinkError::Invalid(_))
    ));
}

#[tokio::test]
async fn unknown_lakehouse_commit_is_unbacked_claim() {
    let dir = tempfile::tempdir().unwrap();
    let lake = tempfile::tempdir().unwrap();
    let state = Arc::new(
        AppState::default()
            .with_dossiers_dir(dir.path())
            .with_lakehouse_root(lake.path()),
    );
    let callers = Arc::new(SessionCallers::new());
    let s = SessionId::new();
    callers.register(s, "alice").await;
    let sink = RuntimeDossierSink::for_state(&state, callers);
    let d = dossier(
        4,
        json!({"data_ref_ids": ["r"], "lakehouse_commit_sha": "a".repeat(64)}),
    );
    assert!(matches!(
        sink.publish_dossier(Some(s), d, &[]).await,
        Err(DossierSinkError::UnbackedClaim(_))
    ));
}

#[tokio::test]
async fn get_round_trips_and_is_caller_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let (_state, callers, sink, s) = setup(&dir).await;
    let d = dossier(5, json!({"data_ref_ids": ["r1"]}));
    let id = d.dossier_id();
    sink.publish_dossier(Some(s), d, &[]).await.unwrap();
    let got = sink.get_dossier(Some(s), id).await.unwrap();
    assert_eq!(got.dossier_id(), id);
    let s2 = SessionId::new();
    callers.register(s2, "bob").await;
    assert!(matches!(
        sink.get_dossier(Some(s2), id).await,
        Err(DossierSinkError::NotFound(_))
    ));
}

#[tokio::test]
async fn unset_state_cell_is_unavailable() {
    let callers = Arc::new(SessionCallers::new());
    let s = SessionId::new();
    callers.register(s, "alice").await;
    let sink = RuntimeDossierSink::new(Arc::new(OnceLock::new()), callers);
    let r = sink
        .publish_dossier(Some(s), dossier(6, json!({"data_ref_ids": ["r"]})), &[])
        .await;
    assert!(matches!(
        r,
        Err(DossierSinkError::Unavailable {
            capability: "runtime_state",
            ..
        })
    ));
}

#[tokio::test]
async fn missing_store_is_unavailable() {
    let state = Arc::new(AppState::default());
    let callers = Arc::new(SessionCallers::new());
    let s = SessionId::new();
    callers.register(s, "alice").await;
    let sink = RuntimeDossierSink::for_state(&state, callers);
    let r = sink
        .publish_dossier(Some(s), dossier(7, json!({"data_ref_ids": ["r"]})), &[])
        .await;
    assert!(matches!(
        r,
        Err(DossierSinkError::Unavailable {
            capability: "research_dossier_store",
            ..
        })
    ));
}
