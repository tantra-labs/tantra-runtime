//! Step 19 Phase 3 integration tests (plan `0029-one-audit-sink`):
//! - `tantra-audit verify` tamper detection across `sebi_audit_ledger`, `AuditJournal`, and rotated
//!   hash-chained auth audit logs (with drain flush on `serve_with_config` shutdown)
//! - `tantra-audit export` (`ndjson` and `csv`)
//! - `tantra-audit reconcile` across `FanOutAuditSink` (order + non-order events) and mismatch detection
//! - `audit_maintenance_pass` Parquet compaction (8-year / 2922-day SEBI manifest) and
//!   `tantra_audit_chain_ok` Prometheus gauge updates on `/metrics`

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use tantra_core::{
    Exchange, FillReport, InstrumentId, Money, OrderAck, OrderRequest, OrderSide, OrderStatus,
    OrderType, Price, Product, Quantity,
};
use tantra_exec_audit::{AsyncAuditWriter, AuditJournal, JournalAuditSink, SystemMeta};
use tantra_exec_core::audit::{AuditEvent, AuditSink, FanOutAuditSink, RiskBreachEvent};
use tantra_runtime_persistence::{AuditLedger, Database};
use tantra_runtime_server::audit_maintenance::audit_maintenance_pass;
use tantra_runtime_server::{
    ApiConfig, AppState, AuthConfig, api_router_with, serve_with_config, verify_auth_audit_log,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;
use tower::ServiceExt;
use uuid::Uuid;

fn audit_bin() -> &'static str {
    env!("CARGO_BIN_EXE_tantra-audit")
}

fn sqlite_file_url(path: &Path) -> String {
    format!("sqlite://{}?mode=rwc", path.display())
}

fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

fn sample_order_events() -> Vec<AuditEvent> {
    let inst = InstrumentId::try_new(Exchange::Nse, "TCS").unwrap();
    let coid_1 = Uuid::from_u128(0xA101);
    let coid_2 = Uuid::from_u128(0xA102);
    let now = Utc::now();

    let req_1 = OrderRequest::with_id(
        coid_1,
        inst.clone(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("3750.00").unwrap()),
        Quantity::from_u64(10),
        "ALGO-CLI-01",
    )
    .with_client_id("acct-cli-1".to_string());

    let req_2 = OrderRequest::with_id(
        coid_2,
        inst.clone(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("4500.00").unwrap()),
        Quantity::from_u64(25),
        "ALGO-CLI-01",
    )
    .with_client_id("acct-cli-1".to_string());

    let ack_1 = OrderAck::new("BRK-CLI-1", req_1.client_order_id, OrderStatus::New, now);

    let fill_1 = FillReport {
        product: Product::Delivery,
        fill_id: "FILL-CLI-1".to_string(),
        order_id: "BRK-CLI-1".to_string(),
        client_order_id: coid_1.into(),
        instrument: inst,
        side: OrderSide::Buy,
        price: Price::from_rupees("3750.00").unwrap(),
        quantity: Quantity::from_u64(10),
        algo_id: "ALGO-CLI-01".into(),
        timestamp: now,
        correlation_id: Some(Uuid::from_u128(0xC001)),
        client_id: Some("acct-cli-1".to_string()),
        account_id: None,
        fee: Money::zero_inr(),
        fee_breakdown: None,
        trace_context: None,
    };

    vec![
        AuditEvent::OrderAttempt {
            timestamp: now,
            request: Box::new(req_1.clone()),
        },
        AuditEvent::BrokerAck {
            request: Box::new(req_1),
            ack: Box::new(ack_1),
            dispatch_duration_us: 250,
        },
        AuditEvent::Cancellation {
            timestamp: now,
            algo_id: "ALGO-CLI-01".to_string(),
            client_id: "acct-cli-1".to_string(),
            client_order_id: Some(coid_1),
            order_id: "BRK-CLI-1".to_string(),
            instrument: "NSE:TCS".to_string(),
            reason: "operator_cancel".to_string(),
            latency_us: 120,
            correlation_id: Uuid::from_u128(0xC002),
        },
        AuditEvent::RiskRefusal {
            timestamp: now,
            request: Box::new(req_2),
            refusal_reason: "price band violation".to_string(),
            eval_duration_us: 45,
        },
        AuditEvent::Fill(Box::new(fill_1)),
    ]
}

async fn flush_and_close_journal_sink(sink: Arc<JournalAuditSink>) {
    sink.flush().await.expect("journal sink flushed");
    tokio::task::spawn_blocking(move || drop(sink))
        .await
        .expect("journal sink dropped cleanly");
}

#[test]
fn verify_without_flags_exits_2() {
    let out = Command::new(audit_bin())
        .arg("verify")
        .output()
        .expect("ran tantra-audit verify");
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("--database-url") && stderr.contains("--journal-dir"),
        "expected usage hint on stderr, got: {stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn table_tamper_detected_by_tantra_audit_verify() {
    let dir = tempfile::tempdir().unwrap();
    let db_url = sqlite_file_url(&dir.path().join("sebi_table.db"));

    let db = Database::connect(&db_url).await.unwrap();
    let ledger = AuditLedger::from_database(db).await.unwrap();
    for ev in sample_order_events().iter().take(3) {
        ledger.record(ev).await.unwrap();
    }

    let ok_out = Command::new(audit_bin())
        .args(["verify", "--database-url", &db_url])
        .output()
        .expect("ran tantra-audit verify");
    assert_eq!(
        ok_out.status.code(),
        Some(0),
        "clean table verify failed: stderr={}",
        String::from_utf8_lossy(&ok_out.stderr)
    );

    // Drop the immutability trigger and mutate row quantity in place.
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();
    let row_id: i64 =
        sqlx::query_scalar("SELECT id FROM sebi_audit_ledger ORDER BY id ASC LIMIT 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("DROP TRIGGER sebi_audit_ledger_no_update")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE sebi_audit_ledger SET quantity = '999' WHERE id = ?")
        .bind(row_id)
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let bad_out = Command::new(audit_bin())
        .args(["verify", "--database-url", &db_url])
        .output()
        .expect("ran tantra-audit verify after tamper");
    assert_eq!(bad_out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&bad_out.stderr);
    assert!(
        stderr.contains("table") && stderr.contains(&row_id.to_string()),
        "expected stderr to name `table` and row id {row_id}, got: {stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn journal_tamper_detected_by_tantra_audit_verify() {
    let dir = tempfile::tempdir().unwrap();
    let journal_dir = dir.path().join("sebi_journal");

    let j_dir = journal_dir.clone();
    let journal = tokio::task::spawn_blocking(move || {
        AuditJournal::open(j_dir, SystemMeta::default()).unwrap()
    })
    .await
    .unwrap();
    let js = Arc::new(JournalAuditSink::from_writer(AsyncAuditWriter::spawn(
        journal,
    )));
    for ev in sample_order_events().iter().take(2) {
        js.record(ev).await.unwrap();
    }
    flush_and_close_journal_sink(js).await;

    let ok_out = Command::new(audit_bin())
        .args(["verify", "--journal-dir", journal_dir.to_str().unwrap()])
        .output()
        .expect("ran tantra-audit verify --journal-dir");
    assert_eq!(
        ok_out.status.code(),
        Some(0),
        "clean journal verify failed: stderr={}",
        String::from_utf8_lossy(&ok_out.stderr)
    );

    // Mutate a byte inside wal-0000000001.jsonl.
    let wal_path = journal_dir.join("wal-0000000001.jsonl");
    let content = std::fs::read_to_string(&wal_path).expect("wal-0000000001.jsonl exists");
    let mutated = content.replacen("ALGO-CLI-01", "ALGO-CLI-99", 1);
    assert_ne!(content, mutated, "expected WAL content mutation");
    std::fs::write(&wal_path, mutated).unwrap();

    let bad_out = Command::new(audit_bin())
        .args(["verify", "--journal-dir", journal_dir.to_str().unwrap()])
        .output()
        .expect("ran tantra-audit verify after journal tamper");
    assert_eq!(bad_out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&bad_out.stderr);
    assert!(
        stderr.contains("journal"),
        "expected stderr to name `journal`, got: {stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_log_rotation_drain_flush_and_tamper_detected_by_tantra_audit_verify() {
    let dir = tempfile::tempdir().unwrap();
    let tokens_path = dir.path().join("tokens.toml");
    let audit_log_path = dir.path().join("auth-audit.log");

    let raw_token = "test-bearer-admin-secret";
    let token_hash = sha256_hex(raw_token);
    std::fs::write(
        &tokens_path,
        format!(
            r#"[[tokens]]
token_id = "tok_adm1"
token_hash = "sha256:{token_hash}"
scopes = ["admin"]
label = "admin-test"
created_at = "2026-01-01T00:00:00Z"
"#
        ),
    )
    .unwrap();

    let mut api_cfg = ApiConfig::default();
    api_cfg.limits.drain_grace = Duration::from_millis(10);
    api_cfg.auth = AuthConfig {
        tokens_file: Some(tokens_path),
        audit_log_path: Some(audit_log_path.clone()),
        jwt_config: None,
        audit_max_bytes: Some(450),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();

    let server_task = tokio::spawn(async move {
        serve_with_config(listener, AppState::default(), &api_cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    // Send 4 authenticated requests (~390 bytes per JSON record -> triggers multiple rotations at 450B).
    for _ in 0..4 {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "GET /metrics HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {raw_token}\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut resp = Vec::new();
        stream.read_to_end(&mut resp).await.unwrap();
        let head = String::from_utf8_lossy(&resp);
        assert!(
            head.starts_with("HTTP/1.1 200"),
            "expected 200 from /metrics, got: {head}"
        );
    }

    // Graceful shutdown must drain and flush the auth audit writer before returning.
    stop_tx.send(()).unwrap();
    server_task
        .await
        .unwrap()
        .expect("serve_with_config drained cleanly");

    let rotated_1 = dir.path().join("auth-audit.log.1");
    assert!(rotated_1.exists(), "expected rotated segment .1 to exist");
    assert!(
        audit_log_path.exists(),
        "expected active auth audit log to exist"
    );

    let verified = verify_auth_audit_log(&audit_log_path).expect("in-process auth audit verify");
    assert_eq!(verified.records, 4);
    assert!(verified.files >= 2);

    let ok_out = Command::new(audit_bin())
        .args(["verify", "--auth-log", audit_log_path.to_str().unwrap()])
        .output()
        .expect("ran tantra-audit verify --auth-log");
    assert_eq!(
        ok_out.status.code(),
        Some(0),
        "clean auth-log verify failed: stderr={}",
        String::from_utf8_lossy(&ok_out.stderr)
    );

    // Corrupt a record in `.1` and confirm verification fails naming `auth-log`.
    let seg1 = std::fs::read_to_string(&rotated_1).unwrap();
    let corrupted = seg1.replacen("granted", "denied!", 1);
    assert_ne!(seg1, corrupted);
    std::fs::write(&rotated_1, corrupted).unwrap();

    let bad_out = Command::new(audit_bin())
        .args(["verify", "--auth-log", audit_log_path.to_str().unwrap()])
        .output()
        .expect("ran tantra-audit verify after auth-log tamper");
    assert_eq!(bad_out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&bad_out.stderr);
    assert!(
        stderr.contains("auth-log"),
        "expected stderr to name `auth-log`, got: {stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn export_ndjson_and_csv_produce_valid_output_with_exact_row_count() {
    let dir = tempfile::tempdir().unwrap();
    let db_url = sqlite_file_url(&dir.path().join("export.db"));

    let db = Database::connect(&db_url).await.unwrap();
    let ledger = AuditLedger::from_database(db).await.unwrap();
    let events = sample_order_events();
    let expected_count = events.len();
    for ev in &events {
        ledger.record(ev).await.unwrap();
    }

    let ndjson_path = dir.path().join("export.ndjson");
    let ndjson_out = Command::new(audit_bin())
        .args([
            "export",
            "--database-url",
            &db_url,
            "--format",
            "ndjson",
            "--output",
            ndjson_path.to_str().unwrap(),
        ])
        .output()
        .expect("ran tantra-audit export ndjson");
    assert_eq!(
        ndjson_out.status.code(),
        Some(0),
        "ndjson export failed: {}",
        String::from_utf8_lossy(&ndjson_out.stderr)
    );
    let ndjson_text = std::fs::read_to_string(&ndjson_path).unwrap();
    let ndjson_lines: Vec<&str> = ndjson_text.lines().filter(|l| !l.is_empty()).collect();
    assert_eq!(ndjson_lines.len(), expected_count);
    for line in ndjson_lines {
        let parsed: serde_json::Value = serde_json::from_str(line).expect("valid JSON line");
        assert!(parsed.get("event_type").is_some());
        assert!(parsed.get("algo_id").is_some());
    }

    let csv_path = dir.path().join("export.csv");
    let csv_out = Command::new(audit_bin())
        .args([
            "export",
            "--database-url",
            &db_url,
            "--format",
            "csv",
            "--output",
            csv_path.to_str().unwrap(),
        ])
        .output()
        .expect("ran tantra-audit export csv");
    assert_eq!(
        csv_out.status.code(),
        Some(0),
        "csv export failed: {}",
        String::from_utf8_lossy(&csv_out.stderr)
    );
    let csv_text = std::fs::read_to_string(&csv_path).unwrap();
    let csv_lines: Vec<&str> = csv_text.lines().filter(|l| !l.is_empty()).collect();
    // 1 header row + exact row count.
    assert_eq!(csv_lines.len(), expected_count + 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn reconcile_succeeds_on_fanout_with_non_order_events_and_fails_on_extra_journal_record() {
    let dir = tempfile::tempdir().unwrap();
    let db_url = sqlite_file_url(&dir.path().join("reconcile.db"));
    let journal_dir = dir.path().join("reconcile_journal");

    let db = Database::connect(&db_url).await.unwrap();
    let ledger = Arc::new(AuditLedger::from_database(db).await.unwrap());

    let j_dir = journal_dir.clone();
    let journal = tokio::task::spawn_blocking(move || {
        AuditJournal::open(j_dir, SystemMeta::default()).unwrap()
    })
    .await
    .unwrap();
    let js = Arc::new(JournalAuditSink::from_writer(AsyncAuditWriter::spawn(
        journal,
    )));

    let fan_out = FanOutAuditSink::new(vec![
        Arc::clone(&ledger) as Arc<dyn AuditSink>,
        Arc::clone(&js) as Arc<dyn AuditSink>,
    ]);

    for ev in &sample_order_events() {
        fan_out.record(ev).await.unwrap();
    }
    // Non-order events are written to `sebi_audit_ledger` and intentionally skipped by `JournalAuditSink`.
    let now = Utc::now();
    let inst = InstrumentId::try_new(Exchange::Nse, "TCS").unwrap();
    fan_out
        .record(&AuditEvent::RiskBreach(RiskBreachEvent {
            ts: now,
            algo_id: "ALGO-CLI-01".to_string(),
            instrument: inst.clone(),
            refusal_reason: "daily notional warning".to_string(),
            rule_code: "daily_notional",
            eval_duration_us: 30,
            requested_qty: Some(Quantity::from_u64(10)),
            requested_price: Some(Price::from_rupees("3750.00").unwrap()),
        }))
        .await
        .unwrap();
    fan_out
        .record(&AuditEvent::EstimatedFill(Box::new(FillReport {
            product: Product::Delivery,
            fill_id: "EST-FILL-1".to_string(),
            order_id: "BRK-CLI-1".to_string(),
            client_order_id: Uuid::from_u128(0xA101).into(),
            instrument: inst.clone(),
            side: OrderSide::Buy,
            price: Price::from_rupees("3750.00").unwrap(),
            quantity: Quantity::from_u64(10),
            algo_id: "ALGO-CLI-01".into(),
            timestamp: now,
            correlation_id: Some(Uuid::from_u128(0xC003)),
            client_id: Some("acct-cli-1".to_string()),
            account_id: None,
            fee: Money::zero_inr(),
            fee_breakdown: None,
            trace_context: None,
        })))
        .await
        .unwrap();

    drop(fan_out);
    flush_and_close_journal_sink(js).await;

    let ok_out = Command::new(audit_bin())
        .args([
            "reconcile",
            "--database-url",
            &db_url,
            "--journal-dir",
            journal_dir.to_str().unwrap(),
        ])
        .output()
        .expect("ran tantra-audit reconcile");
    assert_eq!(
        ok_out.status.code(),
        Some(0),
        "reconcile failed unexpectedly: stderr={}",
        String::from_utf8_lossy(&ok_out.stderr)
    );

    // Append one extra journal-only record so the trails diverge.
    let j_dir2 = journal_dir.clone();
    let journal2 = tokio::task::spawn_blocking(move || {
        AuditJournal::open(j_dir2, SystemMeta::default()).unwrap()
    })
    .await
    .unwrap();
    let js2 = Arc::new(JournalAuditSink::from_writer(AsyncAuditWriter::spawn(
        journal2,
    )));
    let extra_req = OrderRequest::with_id(
        Uuid::from_u128(0xB999),
        InstrumentId::try_new(Exchange::Nse, "INFY").unwrap(),
        OrderSide::Sell,
        OrderType::Market,
        Quantity::from_u64(5),
        "ALGO-CLI-01",
    )
    .with_client_id("acct-cli-1".to_string());
    js2.record(&AuditEvent::OrderAttempt {
        timestamp: Utc::now(),
        request: Box::new(extra_req),
    })
    .await
    .unwrap();
    flush_and_close_journal_sink(js2).await;

    let bad_out = Command::new(audit_bin())
        .args([
            "reconcile",
            "--database-url",
            &db_url,
            "--journal-dir",
            journal_dir.to_str().unwrap(),
        ])
        .output()
        .expect("ran tantra-audit reconcile after divergence");
    assert_eq!(bad_out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&bad_out.stderr);
    assert!(
        stderr.contains("count mismatch") && stderr.contains("extra journal record"),
        "expected stderr to name the discrepancy, got: {stderr}"
    );
}

async fn scrape_metrics(state: AppState) -> String {
    let router = api_router_with(state);
    let response = router
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn audit_maintenance_compacts_parquet_with_sebi_manifest_and_updates_metrics_gauge() {
    let dir = tempfile::tempdir().unwrap();
    let db_url = sqlite_file_url(&dir.path().join("maint.db"));
    let journal_dir = dir.path().join("maint_journal");

    let db = Database::connect(&db_url).await.unwrap();
    let ledger = AuditLedger::from_database(db.clone()).await.unwrap();

    let j_dir = journal_dir.clone();
    let journal = tokio::task::spawn_blocking(move || {
        AuditJournal::open(j_dir, SystemMeta::default()).unwrap()
    })
    .await
    .unwrap();
    let js = Arc::new(JournalAuditSink::from_writer(AsyncAuditWriter::spawn(
        journal,
    )));

    for ev in sample_order_events().iter().take(2) {
        ledger.record(ev).await.unwrap();
        js.record(ev).await.unwrap();
    }
    flush_and_close_journal_sink(js).await;

    let state = AppState::default()
        .with_database(db)
        .with_audit_journal_dir(&journal_dir);

    let report = audit_maintenance_pass(&state).await;
    assert_eq!(report.table_chain_ok, Some(true));
    assert_eq!(report.table_verified_rows, Some(2));
    assert_eq!(report.journal_chain_ok, Some(true));

    let parquet_path = report
        .journal_compacted_path
        .expect("compacted parquet snapshot created");
    assert!(parquet_path.exists(), "parquet snapshot file must exist");

    let mut manifest_os = parquet_path.as_os_str().to_os_string();
    manifest_os.push(".manifest.json");
    let manifest_path = PathBuf::from(manifest_os);
    assert!(
        manifest_path.exists(),
        "expected sidecar manifest {} to exist",
        manifest_path.display()
    );
    let manifest_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&manifest_path).unwrap()).unwrap();
    assert_eq!(
        manifest_json["retention_days"].as_u64(),
        Some(2922),
        "expected 8-year SEBI retention_days == 2922, got: {manifest_json}"
    );

    let metrics_ok = scrape_metrics(state.clone()).await;
    assert!(
        metrics_ok.contains("tantra_audit_chain_ok 1"),
        "expected tantra_audit_chain_ok 1 in /metrics, got:\n{metrics_ok}"
    );

    // Tamper a DB row and run maintenance again -> gauge flips to 0.
    let pool = sqlx::SqlitePool::connect(&db_url).await.unwrap();
    sqlx::query("DROP TRIGGER sebi_audit_ledger_no_update")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE sebi_audit_ledger SET quantity = '777' WHERE id = 1")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let report_tampered = audit_maintenance_pass(&state).await;
    assert_eq!(report_tampered.table_chain_ok, Some(false));

    let metrics_bad = scrape_metrics(state).await;
    assert!(
        metrics_bad.contains("tantra_audit_chain_ok 0"),
        "expected tantra_audit_chain_ok 0 in /metrics, got:\n{metrics_bad}"
    );
}
