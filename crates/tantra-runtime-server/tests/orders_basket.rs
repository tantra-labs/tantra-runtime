//! `POST /orders/basket`: atomic staging in the approval queue, plus `ServeOrdersConfig`.

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind};
use tantra_runtime_server::bootstrap::ServeOrdersConfig;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

fn instrument_id() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "X").unwrap()
}

/// One instrument `X.NSE` (INR equity, lot 25, tick 0.05) with one bar closing at
/// 100; the bar store derives bid = ask = 100, so `reference_price` is 100.
fn state() -> AppState {
    let id = instrument_id();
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

async fn call(app: Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(v2(uri));
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let res = app.oneshot(builder.body(body).unwrap()).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let parsed = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| panic!("{uri}: non-JSON body {:?}", String::from_utf8_lossy(&bytes)));
    (status, parsed)
}

fn v2(uri: &str) -> String {
    if uri.starts_with("/api/") {
        uri.to_string()
    } else {
        format!("/api/v2{uri}")
    }
}

fn leg(symbol: &str) -> Value {
    json!({"instrument_id": {"symbol": symbol, "exchange": "NSE"}, "side": "buy", "qty": 25})
}

fn basket(id: &str, orders: Vec<Value>) -> Value {
    json!({"basket_id": id, "orders": orders})
}

async fn queue_len(app: Router) -> usize {
    let (status, body) = call(app, Method::GET, "/approvals", None).await;
    assert_eq!(status, StatusCode::OK);
    body["data"]["queue"].as_array().map_or(0, Vec::len)
}

#[tokio::test]
async fn disabled_queue_is_503() {
    let app = api_router_with(state());
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders/basket",
        Some(basket("b1", vec![leg("X")])),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("approval_queue_disabled")
    );
    // `GET /approvals` answers an empty queue when the queue is off; nothing was staged.
    let (status, body) = call(app, Method::GET, "/approvals", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["queue"], json!([]));
}

#[tokio::test]
async fn stages_three_orders() {
    let app = api_router_with(state().with_approval_queue(10));
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders/basket",
        Some(basket("b1", vec![leg("X"), leg("X"), leg("X")])),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["status"], json!("queued"));
    assert_eq!(body["data"]["queue_ids"], json!(["b1-0", "b1-1", "b1-2"]));
    assert_eq!(body["data"]["queue_positions"], json!([1, 2, 3]));
    let (_, body) = call(app, Method::GET, "/approvals", None).await;
    let rows = body["data"]["queue"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|r| r["qty"].is_string()));
}

#[tokio::test]
async fn invalid_leg_rejects_all() {
    let app = api_router_with(state().with_approval_queue(10));
    let bad = json!({"side": "buy", "qty": 25});
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders/basket",
        Some(basket("b1", vec![leg("X"), bad])),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["context"]["index"], json!(1));
    assert_eq!(queue_len(app).await, 0);
}

#[tokio::test]
async fn full_queue_is_429_and_atomic() {
    let app = api_router_with(state().with_approval_queue(2));
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders/basket",
        Some(basket("b1", vec![leg("X"), leg("X"), leg("X")])),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(queue_len(app).await, 0);
}

#[tokio::test]
async fn too_many_orders_is_422() {
    let app = api_router_with(state().with_approval_queue(100));
    let legs = (0..101).map(|_| leg("X")).collect();
    let (status, _) = call(
        app,
        Method::POST,
        "/orders/basket",
        Some(basket("b1", legs)),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn a_full_index_basket_of_100_legs_is_staged() {
    let app = api_router_with(state().with_approval_queue(200));
    let legs: Vec<Value> = (0..100).map(|_| leg("X")).collect();
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders/basket",
        Some(basket("nifty100", legs)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"]["queue_ids"].as_array().map(Vec::len),
        Some(100)
    );
    assert_eq!(queue_len(app).await, 100);
}

#[tokio::test]
async fn bad_basket_id_is_422() {
    let app = api_router_with(state().with_approval_queue(10));
    let (status, body) = call(
        app,
        Method::POST,
        "/orders/basket",
        Some(basket("a b", vec![leg("X")])),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["context"]["field"], json!("basket_id"));
}

#[tokio::test]
async fn duplicate_key_in_basket_is_422() {
    let app = api_router_with(state().with_approval_queue(10));
    let mut a = leg("X");
    a["client_order_id"] = json!("dup");
    let (status, _) = call(
        app.clone(),
        Method::POST,
        "/orders/basket",
        Some(basket("b1", vec![a.clone(), a])),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(queue_len(app).await, 0);
}

#[test]
fn orders_config_validates_range() {
    assert!(
        ServeOrdersConfig {
            approval_queue_size: Some(0),
            ..Default::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        ServeOrdersConfig {
            approval_queue_size: Some(10_001),
            ..Default::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        ServeOrdersConfig {
            approval_queue_size: Some(10),
            ..Default::default()
        }
        .validate()
        .is_ok()
    );
    assert!(ServeOrdersConfig::default().validate().is_ok());
}

#[test]
fn orders_config_validates_the_order_retention() {
    let with_days = |days: u64| ServeOrdersConfig {
        order_retention: Some(std::time::Duration::from_secs(days * 86_400)),
        ..Default::default()
    };
    assert!(with_days(0).validate().is_err());
    assert!(with_days(400).validate().is_err());
    assert!(with_days(30).validate().is_ok());
}

#[tokio::test]
async fn restaging_a_pending_basket_is_409_and_queues_nothing_more() {
    let app = api_router_with(state().with_approval_queue(10));
    let body = Some(basket("b1", vec![leg("X"), leg("X")]));
    let (status, _) = call(app.clone(), Method::POST, "/orders/basket", body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let (status, resp) = call(app.clone(), Method::POST, "/orders/basket", body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{resp}");
    assert_eq!(resp["error"]["context"]["reason"], json!("already_pending"));
    let (_, list) = call(app, Method::GET, "/approvals", None).await;
    assert_eq!(list["data"]["queue"].as_array().map(Vec::len), Some(2));
}

#[test]
fn orders_config_validates_the_approval_ttl() {
    let with_ttl = |secs: u64| ServeOrdersConfig {
        approval_ttl: Some(std::time::Duration::from_secs(secs)),
        ..Default::default()
    };
    assert!(with_ttl(0).validate().is_err());
    assert!(with_ttl(59).validate().is_err());
    assert!(with_ttl(86_401).validate().is_err());
    assert!(with_ttl(60).validate().is_ok());
    assert!(with_ttl(30 * 60).validate().is_ok());
    assert!(with_ttl(86_400).validate().is_ok());
}

#[tokio::test]
async fn a_leg_key_claimed_in_the_order_ledger_is_409_and_queues_nothing() {
    use std::sync::Arc;
    use tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID;
    use tantra_runtime_persistence::{
        Database, OrderLedgerRepository, SqlxOrderLedgerStore, StoredLedgerRow, migrate,
    };
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    let store = Arc::new(SqlxOrderLedgerStore::new(&db));
    let now = chrono::Utc::now();
    store
        .claim(&StoredLedgerRow {
            ledger_id: "taken".into(),
            owner: DEFAULT_USER_ID.into(),
            order_json: "{}".into(),
            refusal_json: None,
            terminal: false,
            created_at: now,
            updated_at: now,
            submitted: true,
        })
        .await
        .unwrap();
    let app = api_router_with(
        state()
            .with_approval_queue(10)
            .with_order_ledger_store(store),
    );
    let mut second = leg("X");
    second["client_order_id"] = json!("taken");
    let (status, resp) = call(
        app.clone(),
        Method::POST,
        "/orders/basket",
        Some(basket("b1", vec![leg("X"), second])),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{resp}");
    assert_eq!(resp["error"]["context"]["index"], json!(1));
    assert_eq!(queue_len(app).await, 0);
}
