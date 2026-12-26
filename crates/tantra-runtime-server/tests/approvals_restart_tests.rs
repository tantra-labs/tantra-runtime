//! Durable approval queue (gap 0021, plan 0018 C): pending items survive a restart, a decision
//! is won by exactly one replica, expired items cannot be approved, and a store failure queues
//! and submits nothing.

use rust_decimal_macros::dec;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use chrono::{DateTime, TimeZone, Utc};
use serde_json::{Value, json};
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind};
use tantra_runtime_engine::runtime::clock::FixedWallClock;
use tantra_runtime_persistence::{
    ApprovalRepository, ApprovalStatus, ApprovalStore, ApprovalStoreError, Database, LedgerCursor,
    OrderLedgerRepository, OrderLedgerStoreError, SettleOutcome, SettledRow, StoredApproval,
    StoredLedgerPosition, StoredLedgerRow, migrate,
};
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{AppState, api_router_with};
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

fn placement(key: &str, qty: f64) -> Value {
    json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": "buy",
        "qty": qty,
        "order_type": "limit",
        "price": 90.0,
        "client_order_id": key,
    })
}

async fn row_count(state: &AppState) -> usize {
    let (status, body) = call(state, Method::GET, "/orders", None).await;
    assert_eq!(status, StatusCode::OK);
    body["data"]["orders"].as_array().unwrap().len()
}

async fn state_at(dir: &Path, max: usize) -> AppState {
    let url = format!("sqlite://{}?mode=rwc", dir.join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    base_state()
        .with_approval_queue(max)
        .with_approval_store(Arc::new(ApprovalStore::new(&db)))
}

fn at(h: u32, m: u32) -> DateTime<Utc> {
    // 2026-01-05 is a Monday; 05:00 UTC is 10:30 IST.
    Utc.with_ymd_and_hms(2026, 1, 5, h, m, 0).unwrap()
}

async fn queue_ids(state: &AppState) -> Vec<String> {
    let (status, body) = call(state, Method::GET, "/approvals", None).await;
    assert_eq!(status, StatusCode::OK);
    body["data"]["queue"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["queue_id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn pending_approval_survives_a_restart_and_approves() {
    let dir = tempfile::tempdir().unwrap();
    let first = state_at(dir.path(), 10).await;
    let (status, body) = call(&first, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("queued"));
    assert_eq!(body["data"]["queue_position"], json!(1));
    drop(first);

    let second = state_at(dir.path(), 10).await;
    assert_eq!(queue_ids(&second).await, ["K"]);
    assert_eq!(row_count(&second).await, 0);
    let (status, _) = call(&second, Method::POST, "/approvals/K/approve", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(row_count(&second).await, 1);
    assert!(queue_ids(&second).await.is_empty());
}

#[tokio::test]
async fn two_replicas_approving_one_id_place_one_order() {
    let dir = tempfile::tempdir().unwrap();
    let a = state_at(dir.path(), 10).await;
    let b = state_at(dir.path(), 10).await;
    let (status, _) = call(&a, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(queue_ids(&b).await, ["K"], "visible on the other replica");

    let (sa, _) = call(&a, Method::POST, "/approvals/K/approve", None).await;
    let (sb, _) = call(&b, Method::POST, "/approvals/K/approve", None).await;
    let mut statuses = [sa, sb];
    statuses.sort();
    assert_eq!(statuses, [StatusCode::OK, StatusCode::NOT_FOUND]);
    assert_eq!(row_count(&a).await, 1);
}

#[tokio::test]
async fn a_rejected_item_cannot_be_approved() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_at(dir.path(), 10).await;
    call(&state, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    let (status, body) = call(&state, Method::POST, "/approvals/K/reject", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("rejected"));
    let (status, _) = call(&state, Method::POST, "/approvals/K/approve", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(row_count(&state).await, 0);
}

#[tokio::test]
async fn an_item_older_than_the_ttl_expires() {
    let dir = tempfile::tempdir().unwrap();
    let early = state_at(dir.path(), 10)
        .await
        .with_clock(Arc::new(FixedWallClock(at(5, 0))));
    call(&early, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(queue_ids(&early).await, ["K"]);

    let ttl = Duration::from_secs(30 * 60);
    let within = state_at(dir.path(), 10)
        .await
        .with_approval_ttl(ttl)
        .with_clock(Arc::new(FixedWallClock(at(5, 20))));
    assert_eq!(queue_ids(&within).await, ["K"], "still inside the TTL");

    let late = state_at(dir.path(), 10)
        .await
        .with_approval_ttl(ttl)
        .with_clock(Arc::new(FixedWallClock(at(5, 31))));
    assert!(queue_ids(&late).await.is_empty(), "expired items vanish");
    let (status, _) = call(&late, Method::POST, "/approvals/K/approve", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(row_count(&late).await, 0);
}

struct FailingStore;

fn down() -> ApprovalStoreError {
    ApprovalStoreError::Database(sqlx::Error::PoolTimedOut)
}

#[async_trait]
impl ApprovalRepository for FailingStore {
    async fn enqueue(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: usize,
        _: DateTime<Utc>,
    ) -> Result<usize, ApprovalStoreError> {
        Err(down())
    }
    async fn enqueue_all(
        &self,
        _: &[(String, String)],
        _: &str,
        _: usize,
        _: DateTime<Utc>,
    ) -> Result<Vec<usize>, ApprovalStoreError> {
        Err(down())
    }
    async fn pending_count(&self) -> Result<usize, ApprovalStoreError> {
        Err(down())
    }
    async fn list_pending(&self) -> Result<Vec<StoredApproval>, ApprovalStoreError> {
        Ok(Vec::new())
    }
    async fn decide(
        &self,
        _: &str,
        _: ApprovalStatus,
        _: DateTime<Utc>,
    ) -> Result<Option<StoredApproval>, ApprovalStoreError> {
        Err(down())
    }
    async fn reopen(&self, _: &str) -> Result<bool, ApprovalStoreError> {
        Err(down())
    }
    async fn expire_pending_before(
        &self,
        _: DateTime<Utc>,
        _: DateTime<Utc>,
    ) -> Result<u64, ApprovalStoreError> {
        Ok(0)
    }
    async fn purge_decided_before(&self, _: DateTime<Utc>) -> Result<u64, ApprovalStoreError> {
        Ok(0)
    }

    async fn get(&self, _: &str) -> Result<Option<StoredApproval>, ApprovalStoreError> {
        Err(ApprovalStoreError::Database(sqlx::Error::PoolTimedOut))
    }
}

#[tokio::test]
async fn a_failing_store_queues_and_places_nothing() {
    let state = base_state()
        .with_approval_queue(10)
        .with_approval_store(Arc::new(FailingStore));
    let (status, body) = call(&state, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("approval_store_unavailable")
    );
    assert!(queue_ids(&state).await.is_empty());
    assert_eq!(row_count(&state).await, 0);
    let (status, _) = call(&state, Method::POST, "/approvals/K/approve", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(row_count(&state).await, 0);
}

#[tokio::test]
async fn the_store_bounds_the_queue_and_refuses_duplicate_baskets() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_at(dir.path(), 2).await;
    let basket = json!({
        "basket_id": "b1",
        "orders": [placement("a", 25.0), placement("b", 25.0)],
    });
    let (status, body) = call(&state, Method::POST, "/orders/basket", Some(basket.clone())).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["queue_positions"], json!([1, 2]));

    let (status, body) = call(&state, Method::POST, "/orders/basket", Some(basket)).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("approval_queue_full")
    );

    let roomy = state_at(dir.path(), 10).await;
    let again = json!({"basket_id": "b2", "orders": [placement("a", 25.0)]});
    let (status, body) = call(&roomy, Method::POST, "/orders/basket", Some(again)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["context"]["reason"], json!("already_pending"));
    assert_eq!(queue_ids(&roomy).await, ["a", "b"]);
}

#[tokio::test]
async fn a_decided_key_is_refused_as_decided_not_pending() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_at(dir.path(), 10).await;
    call(&state, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    let (status, _) = call(&state, Method::POST, "/approvals/K/reject", None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = call(&state, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["context"]["reason"], json!("already_decided"));
    assert_eq!(body["error"]["context"]["status"], json!("rejected"));
    assert!(queue_ids(&state).await.is_empty());
}

struct DownLedger;

#[async_trait]
impl OrderLedgerRepository for DownLedger {
    async fn claim(&self, _: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        Err(OrderLedgerStoreError::Database(sqlx::Error::PoolClosed))
    }
    async fn save(&self, _: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        Err(OrderLedgerStoreError::Database(sqlx::Error::PoolClosed))
    }
    async fn get(&self, _: &str) -> Result<Option<StoredLedgerRow>, OrderLedgerStoreError> {
        Err(OrderLedgerStoreError::Database(sqlx::Error::PoolClosed))
    }
    async fn load_since(
        &self,
        _: DateTime<Utc>,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        Ok(Vec::new())
    }
    async fn terminal_before(
        &self,
        _: DateTime<Utc>,
        _: Option<&LedgerCursor>,
        _: u32,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        Ok(Vec::new())
    }
    async fn settle(
        &self,
        _: &[SettledRow],
        _: DateTime<Utc>,
    ) -> Result<SettleOutcome, OrderLedgerStoreError> {
        Ok(SettleOutcome::default())
    }
    async fn load_positions(&self) -> Result<Vec<StoredLedgerPosition>, OrderLedgerStoreError> {
        Ok(Vec::new())
    }
    async fn prune_settled_keys_before(
        &self,
        _: DateTime<Utc>,
    ) -> Result<u64, OrderLedgerStoreError> {
        Ok(0)
    }
    async fn release_claim(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<bool, OrderLedgerStoreError> {
        Err(OrderLedgerStoreError::Database(sqlx::Error::PoolClosed))
    }
}

#[tokio::test]
async fn an_approval_refused_with_503_goes_back_to_pending() {
    let dir = tempfile::tempdir().unwrap();
    let first = state_at(dir.path(), 10).await;
    let (status, _) = call(&first, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    drop(first);

    let second = state_at(dir.path(), 10)
        .await
        .with_order_ledger_store(Arc::new(DownLedger));
    let (status, _) = call(&second, Method::POST, "/approvals/K/approve", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(queue_ids(&second).await, ["K"]);
}
