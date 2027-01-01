//! `POST /orders` idempotency keys against the durable order ledger (gap 0021, plan 0018 B2):
//! the key is stored before the order is submitted, so a retry after a restart or on another
//! replica replays the first answer, and a store failure places nothing.

use rust_decimal_macros::dec;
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
    Database, LedgerCursor, OrderLedgerRepository, OrderLedgerStoreError, SettleOutcome,
    SettledRow, SqlxOrderLedgerStore, StoredLedgerPosition, StoredLedgerRow, migrate,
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
async fn a_key_memory_already_folded_replays_without_reloading_the_row() {
    use rust_decimal_macros::dec;
    use tantra_core::{OrderSide, TimeInForce};
    use tantra_runtime_engine::exec::order_ledger::{Order, OrderStatus, OrderType};
    use tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID;

    let dir = tempfile::tempdir().unwrap();
    let (state, store) = state_at(dir.path()).await;
    let old = Utc::now() - chrono::Duration::days(40);
    let order = Order::new(
        "OLD",
        InstrumentId::try_new(Exchange::Nse, "X").unwrap(),
        OrderSide::Buy,
        OrderType::Limit,
        dec!(10),
        Some(dec!(90)),
        TimeInForce::Day,
        old,
    )
    .with_status(OrderStatus::Cancelled);
    store
        .claim(&StoredLedgerRow {
            ledger_id: "OLD".into(),
            owner: DEFAULT_USER_ID.into(),
            order_json: order.to_stored_json().unwrap(),
            refusal_json: None,
            terminal: true,
            created_at: old,
            updated_at: old,
            submitted: true,
        })
        .await
        .unwrap();

    let (status, _) = call(
        &state,
        Method::POST,
        "/orders",
        Some(placement("OLD", 25.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(row_count(&state).await, 0, "a folded row is not reloaded");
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
        body["data"]["quantity"]
            .as_str()
            .unwrap()
            .parse::<rust_decimal::Decimal>()
            .unwrap(),
        rust_decimal::Decimal::from(25),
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
    assert_eq!(
        replay["data"]["quantity"]
            .as_str()
            .unwrap()
            .parse::<rust_decimal::Decimal>()
            .unwrap(),
        rust_decimal::Decimal::from(25)
    );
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_concurrent_requests_with_one_key_place_one_order() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _) = state_at(dir.path()).await;
    let ((s1, b1), (s2, b2)) = tokio::join!(
        call(&state, Method::POST, "/orders", Some(placement("C", 25.0))),
        call(&state, Method::POST, "/orders", Some(placement("C", 25.0))),
    );
    assert_eq!(s1, StatusCode::OK);
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(b1["data"]["order_id"], b2["data"]["order_id"]);
    assert_eq!(b1, b2);
    assert_eq!(row_count(&state).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_replicas_racing_one_key_place_one_order() {
    let dir = tempfile::tempdir().unwrap();
    let store = store_at(dir.path()).await;
    let a = base_state().with_order_ledger_store(store.clone());
    let b = base_state().with_order_ledger_store(store_at(dir.path()).await);
    let ((s1, b1), (s2, b2)) = tokio::join!(
        call(&a, Method::POST, "/orders", Some(placement("C", 25.0))),
        call(&b, Method::POST, "/orders", Some(placement("C", 25.0))),
    );
    assert!(!s1.is_server_error(), "{s1} {b1}");
    assert!(!s2.is_server_error(), "{s2} {b2}");
    // The loser replays the winner's stored answer (and lists it), so both agree.
    assert_eq!(b1["data"]["order_id"], b2["data"]["order_id"]);
    assert_eq!(b1["data"]["quantity"], b2["data"]["quantity"]);
    assert_eq!(row_count(&a).await, 1);
    assert_eq!(row_count(&b).await, 1);
    assert!(store.get("C").await.unwrap().is_some());
}

#[tokio::test]
async fn a_503_releases_the_key_for_another_owner() {
    let state = base_state().with_order_ledger_store(Arc::new(DownStore));
    let (status, _) = call(&state, Method::POST, "/orders", Some(placement("R", 25.0))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(state.check_client_order_id("R", "someone-else").is_ok());
}

/// Delegates everything to `inner`; `claim` commits, then reports a failure.
struct CommitsThenFails(Arc<SqlxOrderLedgerStore>);

/// Like `CommitsThenFails`, but `get` fails too, so the claim cannot be confirmed.
struct CommitsThenBlind(Arc<SqlxOrderLedgerStore>);

#[async_trait]
impl OrderLedgerRepository for CommitsThenFails {
    async fn claim(&self, r: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        self.0.claim(r).await?;
        Err(OrderLedgerStoreError::Database(sqlx::Error::PoolClosed))
    }
    async fn get(&self, id: &str) -> Result<Option<StoredLedgerRow>, OrderLedgerStoreError> {
        self.0.get(id).await
    }

    async fn save(&self, r: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        self.0.save(r).await
    }
    async fn load_since(
        &self,
        s: DateTime<Utc>,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        self.0.load_since(s).await
    }
    async fn terminal_before(
        &self,
        c: DateTime<Utc>,
        a: Option<&LedgerCursor>,
        l: u32,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        self.0.terminal_before(c, a, l).await
    }
    async fn settle(
        &self,
        r: &[SettledRow],
        n: DateTime<Utc>,
    ) -> Result<SettleOutcome, OrderLedgerStoreError> {
        self.0.settle(r, n).await
    }
    async fn load_positions(&self) -> Result<Vec<StoredLedgerPosition>, OrderLedgerStoreError> {
        self.0.load_positions().await
    }
    async fn prune_settled_keys_before(
        &self,
        c: DateTime<Utc>,
    ) -> Result<u64, OrderLedgerStoreError> {
        self.0.prune_settled_keys_before(c).await
    }
    async fn release_claim(
        &self,
        i: &str,
        o: &str,
        j: &str,
    ) -> Result<bool, OrderLedgerStoreError> {
        self.0.release_claim(i, o, j).await
    }
}

#[async_trait]
impl OrderLedgerRepository for CommitsThenBlind {
    async fn claim(&self, r: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        self.0.claim(r).await?;
        Err(OrderLedgerStoreError::Database(sqlx::Error::PoolClosed))
    }
    async fn get(&self, _: &str) -> Result<Option<StoredLedgerRow>, OrderLedgerStoreError> {
        Err(OrderLedgerStoreError::Database(sqlx::Error::PoolClosed))
    }

    async fn save(&self, r: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        self.0.save(r).await
    }
    async fn load_since(
        &self,
        s: DateTime<Utc>,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        self.0.load_since(s).await
    }
    async fn terminal_before(
        &self,
        c: DateTime<Utc>,
        a: Option<&LedgerCursor>,
        l: u32,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        self.0.terminal_before(c, a, l).await
    }
    async fn settle(
        &self,
        r: &[SettledRow],
        n: DateTime<Utc>,
    ) -> Result<SettleOutcome, OrderLedgerStoreError> {
        self.0.settle(r, n).await
    }
    async fn load_positions(&self) -> Result<Vec<StoredLedgerPosition>, OrderLedgerStoreError> {
        self.0.load_positions().await
    }
    async fn prune_settled_keys_before(
        &self,
        c: DateTime<Utc>,
    ) -> Result<u64, OrderLedgerStoreError> {
        self.0.prune_settled_keys_before(c).await
    }
    async fn release_claim(
        &self,
        i: &str,
        o: &str,
        j: &str,
    ) -> Result<bool, OrderLedgerStoreError> {
        self.0.release_claim(i, o, j).await
    }
}

/// Like `CommitsThenBlind`, but `release_claim` fails too, so the row stays claimed.
struct CommitsThenDark(Arc<SqlxOrderLedgerStore>);

#[async_trait]
impl OrderLedgerRepository for CommitsThenDark {
    async fn claim(&self, r: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        self.0.claim(r).await?;
        Err(OrderLedgerStoreError::Database(sqlx::Error::PoolClosed))
    }
    async fn get(&self, _: &str) -> Result<Option<StoredLedgerRow>, OrderLedgerStoreError> {
        Err(OrderLedgerStoreError::Database(sqlx::Error::PoolClosed))
    }

    async fn save(&self, r: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        self.0.save(r).await
    }
    async fn load_since(
        &self,
        s: DateTime<Utc>,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        self.0.load_since(s).await
    }
    async fn terminal_before(
        &self,
        c: DateTime<Utc>,
        a: Option<&LedgerCursor>,
        l: u32,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        self.0.terminal_before(c, a, l).await
    }
    async fn settle(
        &self,
        r: &[SettledRow],
        n: DateTime<Utc>,
    ) -> Result<SettleOutcome, OrderLedgerStoreError> {
        self.0.settle(r, n).await
    }
    async fn load_positions(&self) -> Result<Vec<StoredLedgerPosition>, OrderLedgerStoreError> {
        self.0.load_positions().await
    }
    async fn prune_settled_keys_before(
        &self,
        c: DateTime<Utc>,
    ) -> Result<u64, OrderLedgerStoreError> {
        self.0.prune_settled_keys_before(c).await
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
async fn a_claim_that_committed_but_reported_failure_is_still_placed() {
    let dir = tempfile::tempdir().unwrap();
    let inner = store_at(dir.path()).await;
    let state = base_state().with_order_ledger_store(Arc::new(CommitsThenFails(inner.clone())));
    let (status, first) = call(&state, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(row_count(&state).await, 1);
    assert!(inner.get("K").await.unwrap().is_some());
    // A fresh replica over the same store replays the stored answer and places nothing.
    let fresh = base_state().with_order_ledger_store(inner);
    let (status, again) = call(&fresh, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again["data"]["order_id"], first["data"]["order_id"]);
    assert_eq!(row_count(&fresh).await, 1);
}

#[tokio::test]
async fn an_unconfirmable_claim_is_released_so_a_retry_places_the_order() {
    let dir = tempfile::tempdir().unwrap();
    let inner = store_at(dir.path()).await;
    let blind = base_state().with_order_ledger_store(Arc::new(CommitsThenBlind(inner.clone())));
    let (status, body) = call(&blind, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("order_ledger_unavailable")
    );
    assert!(inner.get("K").await.unwrap().is_none());

    let retry = base_state().with_order_ledger_store(inner);
    let (status, _) = call(&retry, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(row_count(&retry).await, 1);
}

#[tokio::test]
async fn a_key_resent_after_settling_is_refused_not_placed_again() {
    let dir = tempfile::tempdir().unwrap();
    let (first, store) = state_at(dir.path()).await;
    let (status, _) = call(&first, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    drop(first);

    let mut row = store.get("K").await.unwrap().unwrap();
    row.terminal = true;
    store.save(&row).await.unwrap();
    let settled = SettledRow {
        ledger_id: "K".to_owned(),
        owner: row.owner.clone(),
        instrument_json: "X".to_owned(),
        signed_qty: rust_decimal::Decimal::ZERO,
    };
    let outcome = store.settle(&[settled], Utc::now()).await.unwrap();
    assert_eq!(outcome.deleted, 1);

    let second = base_state().with_order_ledger_store(store.clone());
    let (status, body) = call(&second, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("client_order_id_expired")
    );
    assert_eq!(row_count(&second).await, 0);
    assert!(store.get("K").await.unwrap().is_none());
}

/// Gap 0066: when the claim committed but neither `get` nor `release_claim` can reach the
/// store, the unsubmitted row stays behind; a retry inside the lease is told it is not
/// confirmed instead of being replayed as a placed order.
#[tokio::test]
async fn an_unconfirmed_claim_is_refused_inside_the_lease() {
    let dir = tempfile::tempdir().unwrap();
    let inner = store_at(dir.path()).await;
    let dark = base_state().with_order_ledger_store(Arc::new(CommitsThenDark(inner.clone())));
    let (status, body) = call(&dark, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("order_ledger_unavailable")
    );
    assert!(!inner.get("K").await.unwrap().unwrap().submitted);

    let retry = base_state().with_order_ledger_store(inner.clone());
    let (status, body) = call(&retry, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("claim_unconfirmed")
    );
    assert_eq!(row_count(&retry).await, 0);
}

/// Gap 0066: past the lease the abandoned claim is released and taken over, so the retry
/// places the order.
#[tokio::test]
async fn an_abandoned_claim_is_taken_over_after_the_lease() {
    let dir = tempfile::tempdir().unwrap();
    let inner = store_at(dir.path()).await;
    let dark = base_state().with_order_ledger_store(Arc::new(CommitsThenDark(inner.clone())));
    let (status, _) = call(&dark, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
    let Database::Sqlite(pool) = Database::connect(&url).await.unwrap() else {
        unreachable!("sqlite url");
    };
    sqlx::query("UPDATE order_ledger SET updated_at = $1 WHERE ledger_id = 'K'")
        .bind(Utc::now() - chrono::Duration::minutes(3))
        .execute(&pool)
        .await
        .unwrap();

    let retry = base_state().with_order_ledger_store(inner.clone());
    let (status, first) = call(&retry, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(row_count(&retry).await, 1);
    assert!(inner.get("K").await.unwrap().unwrap().submitted);

    let (status, again) = call(&retry, Method::POST, "/orders", Some(placement("K", 25.0))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again["order_id"], first["order_id"]);
    assert_eq!(row_count(&retry).await, 1);
}
