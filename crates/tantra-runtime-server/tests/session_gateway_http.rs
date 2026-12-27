//! Integration tests for Plan 0028 Phase D4:
//! - Second runtime on same SQLite lease DB gets 503 `session_held_by_other` on `POST /api/v2/orders`
//!   while `GET /api/v2/session` succeeds.
//! - Lease loss (`RenewFailed`) blocks `POST /api/v2/orders` (503) while allowing cancels until `Expired`.
//! - Bad/unreachable live egress self-check refuses startup (fail-closed).

use std::fs::File;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{ArrayRef, Float64Array, Int64Array};
use arrow::record_batch::RecordBatch;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{
    Clock, Currency, Exchange, HolderId, InstrumentId, InstrumentKind, LeaseError, LeaseGrant,
    PortError, SessionKey, SessionLease,
};
use tantra_exec_auth::SessionGateway;
use tantra_runtime_persistence::Database;
use tantra_runtime_persistence::migrations::migrate;
use tantra_runtime_server::market_feed::import::parquet_source::bar_schema;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{AppState, ServeConfig, api_router_with, prepare_server_with_database};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tower::util::ServiceExt;

fn create_parquet_data_dir(root: &Path, name: &str) -> PathBuf {
    let dir = root.join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let schema = Arc::new(bar_schema());
    let col = |v: f64| -> ArrayRef { Arc::new(Float64Array::from(vec![v; 2])) };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![60_000_000_000_i64, 120_000_000_000])),
        col(100.0),
        col(102.0),
        col(99.0),
        col(101.0),
        col(1000.0),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let file = File::create(dir.join("TCS.NSE.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    dir
}

fn test_serve_config(data_dir: PathBuf) -> ServeConfig {
    let mut cfg = ServeConfig::new(data_dir.clone());
    cfg.runs.journals_dir = data_dir.join("_journals");
    cfg.runs.profiles_dir = data_dir.join("_profiles");
    cfg.runs.portfolios_dir = data_dir.join("_portfolios");
    cfg.runs.dossiers_dir = data_dir.join("_dossiers");
    cfg
}

async fn send_json(
    router: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let req_builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    let req = match body {
        Some(v) => req_builder.body(Body::from(v.to_string())).unwrap(),
        None => req_builder.body(Body::empty()).unwrap(),
    };
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_server_gets_session_held_by_other_503_on_orders_while_read_succeeds() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = create_parquet_data_dir(tmp.path(), "data");
    let db_path = tmp.path().join("shared_lease.db");
    let db_url = format!("sqlite://{}", db_path.display());

    let db1 = Database::connect(&db_url).await.unwrap();
    migrate(&db1).await.unwrap();
    let db2 = Database::connect(&db_url).await.unwrap();

    let mut cfg1 = test_serve_config(data_dir.clone());
    cfg1.lease.broker = Some("zerodha".to_string());
    cfg1.lease.api_key_id = Some("key-1".to_string());
    cfg1.lease.holder_id = Some("node-1".to_string());
    cfg1.lease.ttl_secs = 30;

    let prepared1 = prepare_server_with_database(&cfg1, Some(db1))
        .await
        .expect("server 1 should acquire lease");
    let router1 = api_router_with(prepared1.state().clone());

    let mut cfg2 = test_serve_config(data_dir);
    cfg2.lease.broker = Some("zerodha".to_string());
    cfg2.lease.api_key_id = Some("key-1".to_string());
    cfg2.lease.holder_id = Some("node-2".to_string());
    cfg2.lease.ttl_secs = 30;

    let prepared2 = prepare_server_with_database(&cfg2, Some(db2))
        .await
        .expect("server 2 should start in held_by_other mode");
    let router2 = api_router_with(prepared2.state().clone());

    // Server 1 is active.
    let (s1_status, s1_body) = send_json(&router1, Method::GET, "/api/v2/session", None).await;
    assert_eq!(s1_status, StatusCode::OK);
    assert_eq!(s1_body["data"]["active"], json!(true));
    assert_eq!(s1_body["data"]["held_by_other"], json!(false));
    assert_eq!(s1_body["data"]["holder"], json!("node-1"));

    // Server 2 read route succeeds and reports held_by_other = true.
    let (s2_status, s2_body) = send_json(&router2, Method::GET, "/api/v2/session", None).await;
    assert_eq!(s2_status, StatusCode::OK);
    assert_eq!(s2_body["data"]["active"], json!(false));
    assert_eq!(s2_body["data"]["held_by_other"], json!(true));
    assert_eq!(s2_body["data"]["state"], json!("held_by_other"));
    assert_eq!(s2_body["data"]["holder"], json!("node-1"));

    // Server 2 rejects POST /api/v2/orders with 503 session_held_by_other.
    let order_req = json!({
        "instrument_id": {"symbol": "TCS", "exchange": "NSE"},
        "side": "buy",
        "order_type": "limit",
        "qty": 1,
        "price": 100.0
    });
    let (ord_status, ord_body) =
        send_json(&router2, Method::POST, "/api/v2/orders", Some(order_req)).await;
    assert_eq!(ord_status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(ord_body["error"]["code"], json!("session_held_by_other"));
}

#[derive(Debug)]
struct ToggleLease {
    fail_renew: AtomicBool,
    clock: Arc<ManualClock>,
}

#[derive(Debug, Clone)]
struct ManualClock {
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl ManualClock {
    fn new(initial: DateTime<Utc>) -> Self {
        Self {
            now: Arc::new(Mutex::new(initial)),
        }
    }

    fn advance(&self, delta: Duration) {
        let mut guard = self.now.lock().unwrap();
        *guard += chrono::Duration::from_std(delta).unwrap();
    }
}

impl Clock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        *self.now.lock().unwrap()
    }
}

impl SessionLease for ToggleLease {
    fn acquire(
        &self,
        _key: &SessionKey,
        _holder: &HolderId,
        ttl: Duration,
    ) -> Result<LeaseGrant, LeaseError> {
        Ok(LeaseGrant {
            epoch: 1,
            expires_at: self.clock.now() + chrono::Duration::from_std(ttl).unwrap(),
        })
    }

    fn renew(
        &self,
        _key: &SessionKey,
        grant: &LeaseGrant,
        ttl: Duration,
    ) -> Result<LeaseGrant, LeaseError> {
        if self.fail_renew.load(Ordering::SeqCst) {
            return Err(LeaseError::Unavailable(PortError::ConnectionFailed(
                "simulated renew failure".into(),
            )));
        }
        Ok(LeaseGrant {
            epoch: grant.epoch,
            expires_at: self.clock.now() + chrono::Duration::from_std(ttl).unwrap(),
        })
    }

    fn release(&self, _key: &SessionKey, _grant: &LeaseGrant) -> Result<(), LeaseError> {
        Ok(())
    }
}

fn paper_state_for_tcs() -> AppState {
    let id = InstrumentId::try_new(Exchange::Nse, "TCS").unwrap();
    let spec = BarSpecification::new(1, BarAggregation::Minute, PriceType::Last);
    let mut builder = ColumnarSliceBuilder::new(id.clone(), spec);
    builder
        .push(UnixNanos::from_u64(1), 100.0, 100.0, 100.0, 100.0, 1.0)
        .unwrap();
    let dataset = Dataset::from_slices(vec![builder.finish().unwrap()]).unwrap();
    let instrument = Instrument::try_new(
        id,
        InstrumentKind::Equity,
        Currency::Inr,
        dec!(1),
        dec!(0.05),
    )
    .unwrap();
    AppState::from_reader(DatasetReader::new(dataset, vec![instrument]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renew_failed_blocks_new_orders_but_allows_cancel_until_expired() {
    // Use real wall clock for `SessionGateway::acquire_and_start_with_clock` because
    // `GatewayState::check_new_order`/`check_cancel` in `orders.rs` pass `Utc::now()`.
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let lease = Arc::new(ToggleLease {
        fail_renew: AtomicBool::new(false),
        clock: clock.clone(),
    });
    let key = SessionKey::try_new("zerodha", "key-renew").unwrap();
    let holder = HolderId::try_new("node-renew").unwrap();
    // ttl = 300ms -> renew every 100ms.
    let gw = Arc::new(
        SessionGateway::acquire_and_start_with_clock(
            lease.clone(),
            key,
            holder,
            Duration::from_millis(300),
            clock.clone(),
        )
        .await
        .unwrap(),
    );

    let state = paper_state_for_tcs()
        .with_session_gateway(gw.clone())
        .with_session_status(tantra_runtime_api::SessionStatusDto {
            active: true,
            holder: Some("node-renew".to_string()),
            epoch: Some(1),
            state: "active".to_string(),
            ticker_state: "active".to_string(),
            egress_ok: true,
            held_by_other: false,
        });
    let router = api_router_with(state);

    // 1. Active: placing a limit order succeeds.
    let order_req = json!({
        "instrument_id": {"symbol": "TCS", "exchange": "NSE"},
        "side": "buy",
        "order_type": "limit",
        "qty": 1,
        "price": 95.0,
        "client_order_id": "ord-1"
    });
    let (status, _) = send_json(&router, Method::POST, "/api/v2/orders", Some(order_req)).await;
    assert_eq!(status, StatusCode::OK);

    // 2. Flip renew to fail, wait for background renew tick (~120ms) -> RenewFailed.
    lease.fail_renew.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(140)).await;

    let (sess_status, sess_body) = send_json(&router, Method::GET, "/api/v2/session", None).await;
    assert_eq!(sess_status, StatusCode::OK);
    assert_eq!(sess_body["data"]["state"], json!("renew_failed"));
    assert_eq!(sess_body["data"]["active"], json!(false));

    // New order is refused with 503.
    let order_req2 = json!({
        "instrument_id": {"symbol": "TCS", "exchange": "NSE"},
        "side": "buy",
        "order_type": "limit",
        "qty": 1,
        "price": 95.0,
        "client_order_id": "ord-2"
    });
    let (ord2_status, _) =
        send_json(&router, Method::POST, "/api/v2/orders", Some(order_req2)).await;
    assert_eq!(ord2_status, StatusCode::SERVICE_UNAVAILABLE);

    // Cancel still succeeds while in RenewFailed before expiry!
    let (cancel_status, cancel_body) =
        send_json(&router, Method::POST, "/api/v2/orders/ord-1/cancel", None).await;
    assert_eq!(cancel_status, StatusCode::OK);
    assert_eq!(cancel_body["data"]["status"], json!("cancelled"));

    // 3. Advance clock past expires_at and wait for renew loop to transition to Expired.
    clock.advance(Duration::from_secs(1));
    tokio::time::sleep(Duration::from_millis(140)).await;

    let (exp_status, exp_body) = send_json(&router, Method::GET, "/api/v2/session", None).await;
    assert_eq!(exp_status, StatusCode::OK);
    assert_eq!(exp_body["data"]["state"], json!("expired"));

    // Cancel is now refused with 503.
    let (cancel_exp_status, _) =
        send_json(&router, Method::POST, "/api/v2/orders/ord-1/cancel", None).await;
    assert_eq!(cancel_exp_status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn bad_egress_self_check_refuses_startup_in_live_mode() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = create_parquet_data_dir(tmp.path(), "data");

    // Spin up a local mock IP-echo server returning 203.0.113.99.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 512];
            let _ = stream.read(&mut buf).await;
            let body = "203.0.113.99";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let mut cfg = test_serve_config(data_dir);
    cfg.egress.live_egress_check = true;
    cfg.egress.egress_check_url = Some(format!("http://{addr}"));
    cfg.egress.allowed_egress_ips = vec!["198.51.100.1".parse::<IpAddr>().unwrap()];

    let err = prepare_server_with_database(&cfg, None)
        .await
        .err()
        .expect("mismatched egress IP must refuse startup");
    assert!(
        err.to_string().contains("egress"),
        "unexpected error message: {err}"
    );

    server_task.abort();
}
