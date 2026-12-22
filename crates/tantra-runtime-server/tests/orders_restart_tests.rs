//! `POST /orders` idempotency keys against the durable order ledger (gap 0021, plan 0018 B2):
//! the key is stored before the order is submitted, so a retry after a restart or on another
//! replica replays the first answer, and a store failure places nothing.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind};
use tantra_runtime_api::TradingState;
use tantra_runtime_persistence::{
    Database, OrderLedgerRepository, OrderLedgerStoreError, SqlxOrderLedgerStore, StoredLedgerRow,
    migrate,
};
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::order_persistence::restore_order_ledger;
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
    let instrument = Instrument::new(id, InstrumentKind::Equity, Currency::Inr, 25.0, 0.05);
    AppState::from_reader(DatasetReader::new(dataset, vec![instrument]))
}

async fn store_at(dir: &Path) -> Arc<SqlxOrderLedgerStore> {
    let url = format!("sqlite://{}?mode=rwc", dir.join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    Arc::new(SqlxOrderLedgerStore::new(&db))
}

async fn state_at(dir: &Path) -> (AppState, Arc<SqlxOrderLedgerStore>) {
    let store = store_at(dir).await;
    (base_state().with_order_ledger_store(store.clone()), store)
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

#[tokio::test]
async fn a_key_placed_before_a_restart_replays_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let (first, _) = state_at(dir.path()).await;
    let (status, body) = call(&first, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    let order_id = body["data"]["order_id"].clone();
    assert_eq!(order_id, json!("K"));
    drop(first);

    let (second, store) = state_at(dir.path()).await;
    assert_eq!(restore_order_ledger(&second, true).await.unwrap(), 1);
    let (status, body) = call(&second, Method::POST, "/orders", Some(placement("K", 50.0))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["order_id"], order_id);
    assert_eq!(
        body["data"]["quantity"],
        json!(25.0),
        "the first answer, not a new order"
    );
    assert_eq!(row_count(&second).await, 1);
    assert!(store.get("K").await.unwrap().is_some());
}

#[tokio::test]
async fn a_refused_key_replays_the_same_refusal_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (store_a, _) = state_at(dir.path()).await;
    let halted = store_a.with_trading_state(TradingState::Halted);
    let (status, refused) =
        call(&halted, Method::POST, "/orders", Some(placement("R", 25.0))).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(refused["error"]["code"], json!("risk_trading_halted"));
    drop(halted);

    // The new process is not halted: only the stored refusal can produce the same answer.
    let (second, _) = state_at(dir.path()).await;
    restore_order_ledger(&second, true).await.unwrap();
    let (status, replayed) =
        call(&second, Method::POST, "/orders", Some(placement("R", 25.0))).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(replayed, refused);
}

#[tokio::test]
async fn a_second_replica_replays_the_first_answer_and_places_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (a, store) = state_at(dir.path()).await;
    let (status, first) = call(&a, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);

    // Replica B shares the database and never restored.
    let (b, _) = state_at(dir.path()).await;
    assert_eq!(row_count(&b).await, 0);
    let (status, replay) = call(&b, Method::POST, "/orders", Some(placement("K", 75.0))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replay["data"]["order_id"], first["data"]["order_id"]);
    assert_eq!(replay["data"]["quantity"], json!(25.0));
    assert_eq!(row_count(&b).await, 1);

    // Another caller's key is a 409.
    let owner = store.get("K").await.unwrap().unwrap().owner;
    let mut foreign = store.get("K").await.unwrap().unwrap();
    foreign.ledger_id = "F".to_owned();
    foreign.owner = format!("not-{owner}");
    store.claim(&foreign).await.unwrap();
    let (status, body) = call(&b, Method::POST, "/orders", Some(placement("F", 25.0))).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], json!("conflict"));
}

struct DownStore;

#[async_trait]
impl OrderLedgerRepository for DownStore {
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
    async fn prune_terminal_before(&self, _: DateTime<Utc>) -> Result<u64, OrderLedgerStoreError> {
        Ok(0)
    }
}

#[tokio::test]
async fn a_store_failure_refuses_the_placement_with_503() {
    let state = base_state().with_order_ledger_store(Arc::new(DownStore));
    let (status, body) = call(&state, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], json!("service_unavailable"));
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("order_ledger_unavailable")
    );
    assert_eq!(row_count(&state).await, 0);
}

#[tokio::test]
async fn without_a_store_a_repeated_key_still_adds_nothing() {
    let state = base_state();
    for _ in 0..2 {
        let (status, _) = call(&state, Method::POST, "/orders", Some(placement("K", 25.0))).await;
        assert_eq!(status, StatusCode::OK);
    }
    assert_eq!(row_count(&state).await, 1);
}

#[tokio::test]
async fn a_refusal_while_the_store_is_down_is_a_503_not_an_unrecorded_422() {
    // A 422 that is neither stored nor remembered would let a later retry of the key place
    // the order: the first answer must be one the server can repeat.
    let state = base_state()
        .with_order_ledger_store(Arc::new(DownStore))
        .with_trading_state(TradingState::Halted);
    let (status, body) = call(&state, Method::POST, "/orders", Some(placement("H", 25.0))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("order_ledger_unavailable")
    );
    assert_eq!(row_count(&state).await, 0);
}
