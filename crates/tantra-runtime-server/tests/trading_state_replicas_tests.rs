//! Operator trading state reaches every replica through the event log (gap 0021, plan 0018 E).

use rust_decimal_macros::dec;
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind};
use tantra_runtime_persistence::{
    Database, SqlxTradingStateEventStore, StoredTradingStateEvent, TradingStateEventRepository,
    TradingStateEventStoreError, migrate,
};
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{
    AppState, api_router_with, apply_pending_remote_trading_state, apply_remote_trading_state,
    init_trading_state_cursor,
};
use tower::util::ServiceExt;

fn base_state() -> AppState {
    let id = InstrumentId::try_new(Exchange::Nse, "X").unwrap();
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
        dec!(25),
        dec!(0.05),
    )
    .unwrap();
    AppState::from_reader(DatasetReader::new(dataset, vec![instrument]))
}

async fn db() -> Database {
    let dir = std::env::temp_dir().join(format!("tantra-tsr-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    db
}

fn replica(db: &Database) -> AppState {
    base_state().with_trading_state_events(Arc::new(SqlxTradingStateEventStore::new(db)))
}

async fn call(
    state: &AppState,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("/api/v2{uri}"));
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let res = api_router_with(state.clone())
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn put(state: &AppState, to: &str) -> StatusCode {
    call(
        state,
        Method::PUT,
        "/trading-state",
        Some(json!({"state": to, "reason": "test"})),
    )
    .await
    .0
}

async fn current(state: &AppState) -> String {
    let (_, body) = call(state, Method::GET, "/trading-state", None).await;
    body["data"]["state"].as_str().unwrap().to_string()
}

fn placement() -> Value {
    json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": "buy",
        "qty": 1.0,
        "order_type": "limit",
        "price": 90.0,
        "client_order_id": "k1",
    })
}

#[tokio::test]
async fn halt_and_resume_reach_the_other_replica() {
    let db = db().await;
    let (a, b) = (replica(&db), replica(&db));
    assert_ne!(a.replica_id(), b.replica_id());

    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 1);
    assert_eq!(current(&b).await, "halted");
    let (status, _) = call(&b, Method::POST, "/orders", Some(placement())).await;
    assert_ne!(status, StatusCode::OK);
    assert_ne!(status, StatusCode::CREATED);

    assert_eq!(put(&a, "active").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 1);
    assert_eq!(current(&b).await, "active");
}

#[tokio::test]
async fn a_replica_ignores_its_own_events() {
    let db = db().await;
    let a = replica(&db);
    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&a).await, 0);
    assert_eq!(current(&a).await, "halted");
}

#[tokio::test]
async fn a_no_op_put_still_reaches_replicas() {
    let db = db().await;
    let (a, b) = (replica(&db), replica(&db));
    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 1);
    // B resumes locally; A is already halted, so this PUT is a no-op on A.
    assert_eq!(put(&b, "active").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&a).await, 1);
    assert_eq!(current(&a).await, "active");
    assert_eq!(put(&a, "active").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 0);
    // A halted on A while A is halted: appended anyway and applied by a replica that differs.
    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 1);
    assert_eq!(current(&b).await, "halted");
}

#[tokio::test]
async fn a_fresh_replica_skips_old_events() {
    let db = db().await;
    let a = replica(&db);
    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    let c = replica(&db);
    init_trading_state_cursor(&c).await.unwrap();
    assert_eq!(apply_remote_trading_state(&c).await, 0);
    assert_eq!(current(&c).await, "active");
}

struct FailingStore;

#[async_trait]
impl TradingStateEventRepository for FailingStore {
    async fn append(
        &self,
        _: &str,
        _: Option<&str>,
        _: Option<&str>,
        _: &str,
        _: DateTime<Utc>,
    ) -> Result<(), TradingStateEventStoreError> {
        Err(sqlx::Error::PoolClosed.into())
    }
    async fn after(
        &self,
        _: i64,
        _: u32,
    ) -> Result<Vec<StoredTradingStateEvent>, TradingStateEventStoreError> {
        Err(sqlx::Error::PoolClosed.into())
    }
    async fn latest_id(&self) -> Result<i64, TradingStateEventStoreError> {
        Err(sqlx::Error::PoolClosed.into())
    }
    async fn prune_before(&self, _: DateTime<Utc>) -> Result<u64, TradingStateEventStoreError> {
        Err(sqlx::Error::PoolClosed.into())
    }
}

#[tokio::test]
async fn a_failed_append_is_503_and_the_state_still_applies_locally() {
    let a = base_state().with_trading_state_events(Arc::new(FailingStore));
    let (status, body) = call(
        &a,
        Method::PUT,
        "/trading-state",
        Some(json!({"state": "halted", "reason": "test"})),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("trading_state_not_replicated")
    );
    assert_eq!(current(&a).await, "halted");
    assert_eq!(apply_remote_trading_state(&a).await, 0);
}

fn limit_halt(state: &AppState) {
    let now = state.clock.now();
    state.risk_engine.with(|e| {
        let mut snap = e.snapshot(now);
        snap.global_state = tantra_risk::GlobalState::Halted {
            reason: "daily loss limit".into(),
            halted_at: now,
        };
        snap.global_halt_cause = Some(tantra_risk::HaltCause::DailyLoss);
        e.restore_restrictive(&snap, tantra_risk::RestoreScope::Full)
            .expect("restore");
    });
}

fn cause(state: &AppState) -> Option<tantra_risk::HaltCause> {
    state.risk_engine.read(|e| e.global_halt_cause())
}

#[tokio::test]
async fn a_remote_resume_never_lifts_a_local_limit_halt() {
    let db = db().await;
    let (a, b) = (replica(&db), replica(&db));
    limit_halt(&b);
    // A is already active: the PUT is a no-op there but is still appended.
    assert_eq!(put(&a, "active").await, StatusCode::OK);
    assert_eq!(put(&a, "reducing").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 0);
    assert_eq!(current(&b).await, "halted");
    assert_eq!(cause(&b), Some(tantra_risk::HaltCause::DailyLoss));
}

#[tokio::test]
async fn a_remote_halt_then_resume_keeps_the_local_limit_halt() {
    let db = db().await;
    let (a, b) = (replica(&db), replica(&db));
    limit_halt(&b);
    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    assert_eq!(put(&a, "active").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 0);
    assert_eq!(current(&b).await, "halted");
    assert_eq!(cause(&b), Some(tantra_risk::HaltCause::DailyLoss));
    // Still under the limit halt: the deferred intent waits.
    assert!(!apply_pending_remote_trading_state(&b).await);
    assert_eq!(cause(&b), Some(tantra_risk::HaltCause::DailyLoss));
}

#[tokio::test]
async fn a_deferred_remote_halt_applies_once_the_limit_halt_lifts() {
    let db = db().await;
    let (a, b) = (replica(&db), replica(&db));
    limit_halt(&b);
    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 0);
    // The IST day rolls over and the limit halt lifts.
    b.risk_engine.with(|e| {
        e.resume_limit_halts_by(
            &tantra_risk::OperatorId::service("test"),
            chrono::Utc::now(),
        );
    });
    assert_eq!(current(&b).await, "active");
    assert!(apply_pending_remote_trading_state(&b).await);
    assert_eq!(current(&b).await, "halted");
    assert_eq!(cause(&b), Some(tantra_risk::HaltCause::Operator));
    // Applied once.
    assert!(!apply_pending_remote_trading_state(&b).await);
}

/// A local PUT refused with 409 changes nothing, so the remote intent deferred behind the
/// limit halt survives and applies once the halt lifts (review of risk gap 0011).
#[tokio::test]
async fn a_refused_local_put_keeps_the_deferred_remote_intent() {
    let db = db().await;
    let (a, b) = (replica(&db), replica(&db));
    limit_halt(&b);
    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 0);
    let (plain, _) = call(
        &b,
        Method::PUT,
        "/trading-state",
        Some(json!({"state": "active"})),
    )
    .await;
    assert_eq!(plain, StatusCode::CONFLICT);
    // The limit halt lifts without a local decision (as at the IST day change).
    let now = b.clock.now();
    b.risk_engine.with(|e| {
        let _ = e.resume_limit_halts_by(&tantra_risk::OperatorId::service("test"), now);
    });
    assert_eq!(current(&b).await, "active");
    assert!(apply_pending_remote_trading_state(&b).await);
    assert_eq!(current(&b).await, "halted");
}

#[tokio::test]
async fn a_local_put_drops_the_deferred_remote_intent() {
    let db = db().await;
    let (a, b) = (replica(&db), replica(&db));
    limit_halt(&b);
    assert_eq!(put(&a, "halted").await, StatusCode::OK);
    assert_eq!(apply_remote_trading_state(&b).await, 0);
    // B's own operator resumes B; the remote halt deferred earlier must not come back.
    // The limit halt now needs the explicit override (plain `active` answers 409).
    let (plain, _) = call(
        &b,
        Method::PUT,
        "/trading-state",
        Some(json!({"state": "active"})),
    )
    .await;
    assert_eq!(plain, StatusCode::CONFLICT);
    let (lifted, _) = call(
        &b,
        Method::PUT,
        "/trading-state",
        Some(json!({"state": "active", "reason": "test", "override_limit_halt": true})),
    )
    .await;
    assert_eq!(lifted, StatusCode::OK);
    assert_eq!(current(&b).await, "active");
    assert!(!apply_pending_remote_trading_state(&b).await);
    assert_eq!(current(&b).await, "active");
}
