//! Plan 0014 slice B1b (gap 0041): `/research/dossiers` with server-side receipt verification.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{TimeZone, Utc};
use serde_json::{Value, json};
use tantra_research::{ResearchDossier, VerificationStatus};
use tantra_runtime_api_rest::{AppState, FileDossierStore, api_router_with};
use tantra_runtime_persistence::dossiers::{
    DossierServerCheck, MAX_LIST_LIMIT, ResearchDossierRepository, StoredDossier,
};
use tower::util::ServiceExt;

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    let body = match body {
        Some(v) => {
            req = req.header("content-type", "application/json");
            Body::from(serde_json::to_vec(&v).unwrap())
        }
        None => Body::empty(),
    };
    let res = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let v = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, v)
}

fn dossier(n: u128, receipt_extra: Value) -> Value {
    let mut receipt = json!({
        "receipt_id": format!("00000000-0000-4000-8000-{:012}", n + 1000),
        "as_of_ist": "2026-11-27T15:30:00+05:30",
        "fee_schedule_id": "nse-equity-2026",
        "status": "verified"
    });
    for (k, v) in receipt_extra.as_object().unwrap() {
        receipt[k] = v.clone();
    }
    json!({
        "dossier_id": format!("00000000-0000-4000-8000-{n:012}"),
        "use_case": "custom_research",
        "question": "q",
        "summary": "s",
        "receipt": receipt
    })
}

fn app(dir: &tempfile::TempDir) -> axum::Router {
    api_router_with(AppState::default().with_dossiers_dir(dir.path()))
}

fn text(v: &Value) -> String {
    v.to_string()
}

#[tokio::test]
async fn post_with_data_ref_is_downgraded_and_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(&dir);
    let d = dossier(1, json!({"data_ref_ids": ["ref-1"]}));
    let (st, body) = call(&app, "POST", "/api/v2/research/dossiers", Some(d.clone())).await;
    assert_eq!(st, StatusCode::CREATED, "{body}");
    let data = &body["data"];
    assert_eq!(data["server_check"]["status"], "partial_unavailable");
    assert!(text(&data["server_check"]["unverifiable"]).contains("data_ref:ref-1"));

    let id = d["dossier_id"].as_str().unwrap();
    let (st, got) = call(
        &app,
        "GET",
        &format!("/api/v2/research/dossiers/{id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{got}");
    assert_eq!(got["data"]["dossier"]["receipt"]["status"], "verified");
    assert_eq!(got["data"]["server_check"]["status"], "partial_unavailable");

    let (st, list) = call(&app, "GET", "/api/v2/research/dossiers", None).await;
    assert_eq!(st, StatusCode::OK);
    let rows = list["data"]["dossiers"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["claimed_status"], "verified");
    assert_eq!(rows[0]["server_status"], "partial_unavailable");
}

#[tokio::test]
async fn claimed_partial_status_is_not_changed() {
    // A verified receipt always cites a run or data ref, which the server cannot fully check, so
    // the no-downgrade path is exercised with a claimed partial_unavailable receipt.
    let dir = tempfile::tempdir().unwrap();
    let app = app(&dir);
    let d = dossier(
        2,
        json!({"status": "partial_unavailable", "unavailable_capabilities": ["options_chain"]}),
    );
    let (st, body) = call(&app, "POST", "/api/v2/research/dossiers", Some(d)).await;
    assert_eq!(st, StatusCode::CREATED, "{body}");
    assert_eq!(
        body["data"]["server_check"]["status"],
        "partial_unavailable"
    );
}

#[tokio::test]
async fn backtest_runs_without_run_service_are_unverifiable() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(&dir);
    let d = dossier(3, json!({"backtest_run_ids": ["bt-1"]}));
    let (st, body) = call(&app, "POST", "/api/v2/research/dossiers", Some(d)).await;
    assert_eq!(st, StatusCode::CREATED, "{body}");
    assert_eq!(
        body["data"]["server_check"]["status"],
        "partial_unavailable"
    );
    assert!(text(&body["data"]["server_check"]["unverifiable"]).contains("no run service"));
}

#[tokio::test]
async fn unknown_lakehouse_commit_is_422() {
    let dir = tempfile::tempdir().unwrap();
    let lake = tempfile::tempdir().unwrap();
    let app = api_router_with(
        AppState::default()
            .with_dossiers_dir(dir.path())
            .with_lakehouse_root(lake.path()),
    );
    let d = dossier(
        4,
        json!({"data_ref_ids": ["r"], "lakehouse_commit_sha": "a".repeat(64)}),
    );
    let (st, body) = call(&app, "POST", "/api/v2/research/dossiers", Some(d)).await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(text(&body).contains("unknown_lakehouse_commit"), "{body}");
}

#[tokio::test]
async fn duplicate_unknown_and_invalid_requests() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(&dir);
    let d = dossier(5, json!({"data_ref_ids": ["r"]}));
    let (st, _) = call(&app, "POST", "/api/v2/research/dossiers", Some(d.clone())).await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, body) = call(&app, "POST", "/api/v2/research/dossiers", Some(d)).await;
    assert_eq!(st, StatusCode::CONFLICT, "{body}");

    let (st, _) = call(
        &app,
        "GET",
        "/api/v2/research/dossiers/00000000-0000-4000-8000-0000000000ff",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = call(&app, "GET", "/api/v2/research/dossiers/not-a-uuid", None).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let mut bad = dossier(6, json!({"data_ref_ids": ["r"]}));
    bad["use_case"] = json!("capital_deployment");
    let (st, _) = call(&app, "POST", "/api/v2/research/dossiers", Some(bad)).await;
    assert!(st.is_client_error(), "{st}");
}

#[tokio::test]
async fn no_store_is_503() {
    let app = api_router_with(AppState::default());
    let (st, body) = call(&app, "GET", "/api/v2/research/dossiers", None).await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(text(&body).contains("no_dossier_store"));
}

fn stored(n: u128, secs: i64) -> StoredDossier {
    let dossier: ResearchDossier =
        serde_json::from_value(dossier(n, json!({"data_ref_ids": ["r"]}))).unwrap();
    StoredDossier {
        dossier,
        check: DossierServerCheck {
            status: VerificationStatus::PartialUnavailable,
            checked: vec![],
            unverifiable: vec!["data_ref:r".into()],
        },
        created_at: Utc.timestamp_opt(1_800_000_000 + secs, 0).unwrap(),
    }
}

#[tokio::test]
async fn file_store_lists_newest_first_clamps_and_scopes_by_user() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileDossierStore::new(dir.path());
    store.insert("alice", &stored(1, 0)).await.unwrap();
    store.insert("alice", &stored(2, 10)).await.unwrap();
    store.insert("alice", &stored(3, 5)).await.unwrap();

    let all = store.list("alice", 10).await.unwrap();
    let order: Vec<_> = all
        .iter()
        .map(|m| m.dossier_id.0.as_u128() & 0xffff)
        .collect();
    assert_eq!(order, vec![2, 3, 1]);
    assert_eq!(all[0].claimed_status, VerificationStatus::Verified);
    assert_eq!(all[0].server_status, VerificationStatus::PartialUnavailable);

    assert_eq!(store.list("alice", 0).await.unwrap().len(), 1);
    assert_eq!(
        store
            .list("alice", MAX_LIST_LIMIT + 1000)
            .await
            .unwrap()
            .len(),
        3
    );
    assert!(store.list("bob", 10).await.unwrap().is_empty());
    assert!(store.get("bob", all[0].dossier_id).await.unwrap().is_none());
    assert!(store.insert("../x", &stored(9, 0)).await.is_err());
}

#[tokio::test]
async fn unknown_backtest_run_is_422_with_run_service() {
    let dir = tempfile::tempdir().unwrap();
    let journals = tempfile::tempdir().unwrap();
    let state = AppState::default()
        .with_dossiers_dir(dir.path())
        .with_journals_dir(
            journals.path(),
            tantra_runtime_api_rest::RunServiceConfig::default(),
        )
        .unwrap();
    let app = api_router_with(state);
    let d = dossier(7, json!({"backtest_run_ids": ["no-such-run"]}));
    let (st, body) = call(&app, "POST", "/api/v2/research/dossiers", Some(d)).await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(text(&body).contains("unknown_backtest_run"), "{body}");
}

#[tokio::test]
async fn receipt_evidence_is_capped() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(&dir);
    let refs: Vec<String> = (0..=tantra_runtime_api_rest::dossiers::MAX_RECEIPT_EVIDENCE_IDS)
        .map(|i| format!("ref-{i}"))
        .collect();
    let d = dossier(8, json!({"data_ref_ids": refs}));
    let (st, body) = call(&app, "POST", "/api/v2/research/dossiers", Some(d)).await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(text(&body).contains("too_much_evidence"), "{body}");
}

#[tokio::test]
async fn post_publishes_a_dossier_event() {
    let dir = tempfile::tempdir().unwrap();
    let state = AppState::default().with_dossiers_dir(dir.path());
    let mut rx = state.dossier_events.subscribe();
    let app = api_router_with(state);
    let d = dossier(7, json!({"data_ref_ids": ["r"]}));
    let (st, body) = call(&app, "POST", "/api/v2/research/dossiers", Some(d)).await;
    assert_eq!(st, StatusCode::CREATED, "{body}");
    let ev = rx.try_recv().unwrap();
    assert_eq!(ev.owner, tantra_runtime_api_rest::DEFAULT_USER_ID);
    assert_eq!(
        serde_json::to_value(ev.meta.dossier_id).unwrap(),
        json!("00000000-0000-4000-8000-000000000007")
    );
    assert_eq!(
        serde_json::to_value(ev.meta.server_status).unwrap(),
        json!("partial_unavailable")
    );

    // A rejected POST publishes nothing.
    let (st, _) = call(
        &app,
        "POST",
        "/api/v2/research/dossiers",
        Some(json!({"bogus": true})),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn file_store_update_check_rewrites_and_is_caller_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileDossierStore::new(dir.path());
    let d = stored(1, 0);
    let id = d.dossier.dossier_id();
    store.insert("alice", &d).await.unwrap();
    let new_check = DossierServerCheck {
        status: VerificationStatus::Verified,
        checked: vec!["data_ref:r".into()],
        unverifiable: vec![],
    };
    let updated = store.update_check("alice", id, &new_check).await.unwrap();
    assert_eq!(updated.map(|u| u.check), Some(new_check.clone()));
    let got = store.get("alice", id).await.unwrap().unwrap();
    assert_eq!(got.check, new_check);
    assert_eq!(got.dossier, d.dossier);
    assert_eq!(got.created_at, d.created_at);
    assert_eq!(
        store.list("alice", 10).await.unwrap()[0].server_status,
        VerificationStatus::Verified
    );
    assert!(
        store
            .update_check("bob", id, &new_check)
            .await
            .unwrap()
            .is_none()
    );
    let other = stored(2, 0).dossier.dossier_id();
    assert!(
        store
            .update_check("alice", other, &new_check)
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.update_check("../x", id, &new_check).await.is_err());
}

fn verify_uri(d: &Value) -> String {
    format!(
        "/api/v2/research/dossiers/{}/verify",
        d["dossier_id"].as_str().unwrap()
    )
}

#[tokio::test]
async fn verify_recomputes_check_and_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(&dir);
    let d = dossier(11, json!({"data_ref_ids": ["ref-1"]}));
    let (_, posted) = call(&app, "POST", "/api/v2/research/dossiers", Some(d.clone())).await;
    let (st, first) = call(&app, "POST", &verify_uri(&d), None).await;
    assert_eq!(st, StatusCode::OK, "{first}");
    assert_eq!(
        first["data"]["server_check"],
        posted["data"]["server_check"]
    );
    assert_eq!(first["data"]["created_at"], posted["data"]["created_at"]);
    assert_eq!(first["data"]["dossier"], posted["data"]["dossier"]);
    let (st, second) = call(&app, "POST", &verify_uri(&d), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(first, second);
}

#[tokio::test]
async fn verify_is_caller_scoped_and_unknown_is_404() {
    let dir = tempfile::tempdir().unwrap();
    let app = app(&dir);
    let other = stored(12, 0);
    FileDossierStore::new(dir.path())
        .insert("alice", &other)
        .await
        .unwrap();
    let id = other.dossier.dossier_id();
    let (st, body) = call(
        &app,
        "POST",
        &format!("/api/v2/research/dossiers/{id}/verify"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "{body}");
    let (st, body) = call(
        &app,
        "POST",
        "/api/v2/research/dossiers/00000000-0000-4000-8000-0000000000ff/verify",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "{body}");
    let (st, _) = call(&app, "POST", "/api/v2/research/dossiers/nope/verify", None).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let none = api_router_with(AppState::default());
    let (st, _) = call(
        &none,
        "POST",
        &format!("/api/v2/research/dossiers/{id}/verify"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn verify_downgrades_when_evidence_no_longer_verifies_and_publishes_event() {
    let dir = tempfile::tempdir().unwrap();
    let lake = tempfile::tempdir().unwrap();
    let sha = "a".repeat(64);
    std::fs::create_dir_all(lake.path().join("commits")).unwrap();
    let commit_path = lake.path().join("commits").join(format!("{sha}.json"));
    std::fs::write(
        &commit_path,
        json!({
            "parent_sha": null,
            "tree_hash": "t",
            "created_at_utc": "2026-11-27T10:00:00Z",
            "as_of_ist": "2026-11-27",
            "schema_version": 3,
            "summary": "s"
        })
        .to_string(),
    )
    .unwrap();
    let state = AppState::default()
        .with_dossiers_dir(dir.path())
        .with_lakehouse_root(lake.path());
    let mut rx = state.dossier_events.subscribe();
    let app = api_router_with(state);
    let d = dossier(
        13,
        json!({"data_ref_ids": ["r"], "lakehouse_commit_sha": sha}),
    );
    let (st, body) = call(&app, "POST", "/api/v2/research/dossiers", Some(d.clone())).await;
    assert_eq!(st, StatusCode::CREATED, "{body}");
    assert!(text(&body["data"]["server_check"]["checked"]).contains("lakehouse_commit"));
    let _ = rx.try_recv().unwrap();

    std::fs::remove_file(&commit_path).unwrap();
    let (st, body) = call(&app, "POST", &verify_uri(&d), None).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"]["server_check"]["status"],
        "unverified_rejected"
    );
    assert!(
        text(&body["data"]["server_check"]["unverifiable"]).contains("lakehouse commit"),
        "{body}"
    );
    let (_, got) = call(
        &app,
        "GET",
        &format!(
            "/api/v2/research/dossiers/{}",
            d["dossier_id"].as_str().unwrap()
        ),
        None,
    )
    .await;
    assert_eq!(got["data"]["server_check"]["status"], "unverified_rejected");

    let ev = rx.try_recv().unwrap();
    assert_eq!(ev.owner, tantra_runtime_api_rest::DEFAULT_USER_ID);
    assert_eq!(
        serde_json::to_value(ev.meta.server_status).unwrap(),
        json!("unverified_rejected")
    );
}
