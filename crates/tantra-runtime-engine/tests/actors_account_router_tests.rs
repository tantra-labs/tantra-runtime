//! Gap 0053 (slice 2a): `AccountRouter` keeps every order on its own client's
//! account, never fails over across accounts, and refuses ambiguity.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::Utc;
use tantra_core::{
    Exchange, InstrumentId, OrderAck, OrderRequest, OrderSide, OrderStatus, OrderType, Price,
    Quantity,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutor, InMemoryOrderCorrelationStore, OrderSnapshot, Product,
};
use tantra_exec_router::BrokerCostModel;
use tantra_risk::{RiskEngine, SharedRiskEngine};
use tantra_runtime_engine::actors::{AccountRouter, RoutedAccount};
use uuid::Uuid;

/// Records every call; behaviour is scripted per test.
struct Scripted {
    name: String,
    order_id: String,
    calls: Mutex<Vec<String>>,
    place_error: Mutex<Option<String>>,
    book: Mutex<Result<Vec<OrderSnapshot>, String>>,
}

impl Scripted {
    fn new(name: &str, order_id: &str) -> Arc<Self> {
        Arc::new(Self {
            name: name.into(),
            order_id: order_id.into(),
            calls: Mutex::new(Vec::new()),
            place_error: Mutex::new(None),
            book: Mutex::new(Ok(Vec::new())),
        })
    }
    fn record(&self, what: &str) {
        self.calls.lock().unwrap().push(what.to_string());
    }
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
    fn count(&self, prefix: &str) -> usize {
        self.calls()
            .iter()
            .filter(|c| c.starts_with(prefix))
            .count()
    }
}

#[async_trait]
impl BrokerExecutor for Scripted {
    fn name(&self) -> &str {
        &self.name
    }
    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        self.record("place");
        if let Some(e) = self.place_error.lock().unwrap().clone() {
            return Err(BrokerError::Transport(e));
        }
        Ok(OrderAck::new(
            self.order_id.clone(),
            req.client_order_id,
            OrderStatus::New,
            Utc::now(),
        ))
    }
    async fn cancel_order(&self, order_id: &str) -> Result<(), BrokerError> {
        self.record(&format!("cancel:{order_id}"));
        Ok(())
    }
    async fn modify_order(
        &self,
        order_id: &str,
        _p: Option<Price>,
        _q: Option<Quantity>,
    ) -> Result<OrderAck, BrokerError> {
        self.record(&format!("modify:{order_id}"));
        Ok(OrderAck::new(
            order_id,
            tantra_core::ClientOrderId::from_uuid(Uuid::nil()),
            OrderStatus::New,
            Utc::now(),
        ))
    }
    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError> {
        self.record(&format!("status:{order_id}"));
        Ok(OrderStatus::New)
    }
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        self.record("book");
        self.book
            .lock()
            .unwrap()
            .clone()
            .map_err(BrokerError::Transport)
    }
}

fn instr() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap()
}

fn request(n: u128, client: Option<&str>) -> OrderRequest {
    let r = OrderRequest::with_id(
        Uuid::from_u128(n),
        instr(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("100.00").unwrap()),
        Quantity::from_u64(10),
        "ALGO-1",
    );
    match client {
        Some(c) => r.with_client_id(c),
        None => r,
    }
}

fn snapshot(order_id: &str, client: Uuid) -> OrderSnapshot {
    OrderSnapshot {
        order_id: order_id.to_string(),
        client_order_id: Some(client),
        exchange_order_id: None,
        tag: None,
        instrument: instr(),
        side: OrderSide::Buy,
        order_type: OrderType::Limit(Price::from_rupees("100.00").unwrap()),
        quantity: Quantity::from_u64(10),
        filled_quantity: Quantity::from_u64(0),
        price: Some(Price::from_rupees("100.00").unwrap()),
        trigger_price: None,
        status: OrderStatus::New,
        product: None,
        timestamp: Utc::now(),
        average_price: None,
    }
}

fn acct(name: &str, b: &Arc<Scripted>) -> RoutedAccount {
    RoutedAccount {
        account: name.to_string(),
        executor: b.clone(),
        cost: BrokerCostModel::FlatFee { fee: 10.into() },
        product: Product::Delivery,
    }
}

fn router_with(
    accounts: Vec<RoutedAccount>,
    risk: &SharedRiskEngine,
) -> Result<AccountRouter, BrokerError> {
    AccountRouter::new(
        accounts,
        Arc::new(InMemoryOrderCorrelationStore::new(64)),
        risk.clone(),
        Arc::new(Utc::now),
    )
}

struct Rig {
    a: Arc<Scripted>,
    b: Arc<Scripted>,
    risk: SharedRiskEngine,
    router: AccountRouter,
}

fn rig(a_id: &str, b_id: &str) -> Rig {
    let a = Scripted::new("A", a_id);
    let b = Scripted::new("B", b_id);
    let risk = SharedRiskEngine::new(RiskEngine::default());
    let router = router_with(vec![acct("acc-a", &a), acct("acc-b", &b)], &risk).unwrap();
    Rig { a, b, risk, router }
}

#[tokio::test]
async fn order_goes_only_to_its_clients_account() {
    let r = rig("A1", "B1");
    let ack = r
        .router
        .place_order(request(1, Some("acc-b")))
        .await
        .unwrap();
    assert_eq!(ack.order_id, "B1");
    assert_eq!(r.b.count("place"), 1);
    assert_eq!(r.a.count("place"), 0);
}

#[tokio::test]
async fn missing_or_unknown_client_id_is_refused_without_calling_a_broker() {
    let r = rig("A1", "B1");
    for req in [request(1, None), request(2, Some("nobody"))] {
        let err = r.router.place_order(req).await.unwrap_err();
        assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
    }
    assert!(r.a.calls().is_empty() && r.b.calls().is_empty());
}

#[tokio::test]
async fn transport_failure_on_one_account_is_not_retried_on_another() {
    let r = rig("A1", "B1");
    *r.a.place_error.lock().unwrap() = Some("down".to_string());
    let err = r
        .router
        .place_order(request(1, Some("acc-a")))
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::Transport(_)), "{err:?}");
    assert_eq!(r.b.count("place"), 0);
    assert_eq!(r.a.count("place"), 1);
}

#[tokio::test]
async fn cancel_goes_to_the_owner_only() {
    let r = rig("A1", "B1");
    r.router
        .place_order(request(1, Some("acc-a")))
        .await
        .unwrap();
    r.router.cancel_order("A1").await.unwrap();
    assert_eq!(r.a.count("cancel:A1"), 1);
    assert_eq!(r.b.count("cancel"), 0);
    let err = r.router.cancel_order("ZZ").await.unwrap_err();
    assert!(matches!(err, BrokerError::OrderNotFound(_)), "{err:?}");
}

#[tokio::test]
async fn an_order_id_owned_by_two_accounts_is_never_cancelled() {
    let r = rig("SAME", "SAME");
    r.router
        .place_order(request(1, Some("acc-a")))
        .await
        .unwrap();
    r.router
        .place_order(request(2, Some("acc-b")))
        .await
        .unwrap();
    let err = r.router.cancel_order("SAME").await.unwrap_err();
    match err {
        BrokerError::InvalidRequest(m) => assert!(m.contains("ambiguous"), "{m}"),
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(r.a.count("cancel"), 0);
    assert_eq!(r.b.count("cancel"), 0);
}

#[tokio::test]
async fn halted_engine_refuses_place_and_modify_but_allows_cancel() {
    let r = rig("A1", "B1");
    r.router
        .place_order(request(1, Some("acc-a")))
        .await
        .unwrap();
    r.router
        .modify_order("A1", None, Some(Quantity::from_u64(5)))
        .await
        .unwrap();
    assert_eq!(r.a.count("modify"), 1);

    r.risk
        .with(|e| e.halt_global("test".to_string(), Utc::now()));
    let err = r
        .router
        .place_order(request(2, Some("acc-a")))
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
    let err = r
        .router
        .modify_order("A1", None, Some(Quantity::from_u64(6)))
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
    assert_eq!(r.a.count("place"), 1);
    assert_eq!(r.a.count("modify"), 1);

    r.router.cancel_order("A1").await.unwrap();
    assert_eq!(r.a.count("cancel:A1"), 1);
}

#[tokio::test]
async fn order_book_fails_if_any_account_fails() {
    let r = rig("A1", "B1");
    *r.a.book.lock().unwrap() = Ok(vec![snapshot("A9", Uuid::from_u128(9))]);
    assert_eq!(r.router.fetch_order_book().await.unwrap().len(), 1);
    *r.b.book.lock().unwrap() = Err("b down".to_string());
    assert!(r.router.fetch_order_book().await.is_err());
}

#[tokio::test]
async fn find_by_client_order_id_makes_the_order_cancellable() {
    let r = rig("A1", "B1");
    let uuid = Uuid::from_u128(77);
    *r.b.book.lock().unwrap() = Ok(vec![snapshot("B77", uuid)]);
    assert!(matches!(
        r.router.cancel_order("B77").await,
        Err(BrokerError::OrderNotFound(_))
    ));
    let found = r.router.find_by_client_order_id(uuid).await.unwrap();
    assert_eq!(found.unwrap().order_id, "B77");
    r.router.cancel_order("B77").await.unwrap();
    assert_eq!(r.b.count("cancel:B77"), 1);
    assert_eq!(r.a.count("cancel"), 0);
}

#[tokio::test]
async fn find_returns_the_error_when_not_found_and_an_account_failed() {
    let r = rig("A1", "B1");
    *r.a.book.lock().unwrap() = Err("a down".to_string());
    let res = r.router.find_by_client_order_id(Uuid::from_u128(5)).await;
    assert!(res.is_err(), "{res:?}");
}

#[tokio::test]
async fn rehydrate_error_names_the_account() {
    let r = rig("A1", "B1");
    *r.a.book.lock().unwrap() = Ok(vec![snapshot("A5", Uuid::from_u128(5))]);
    assert_eq!(r.router.rehydrate().await.unwrap(), 1);
    *r.b.book.lock().unwrap() = Err("b down".to_string());
    let err = r.router.rehydrate().await.unwrap_err();
    assert!(matches!(err, BrokerError::Transport(_)), "{err:?}");
    assert!(err.to_string().contains("acc-b"), "{err}");
}

#[tokio::test]
async fn duplicate_and_empty_accounts_are_refused() {
    let a = Scripted::new("A", "A1");
    let risk = SharedRiskEngine::new(RiskEngine::default());
    assert!(router_with(vec![], &risk).is_err());
    assert!(router_with(vec![acct("", &a)], &risk).is_err());
    assert!(router_with(vec![acct("x", &a), acct("x", &a)], &risk).is_err());
}

#[tokio::test]
async fn status_goes_to_the_owner_and_single_account_is_the_fallback() {
    let r = rig("A1", "B1");
    r.router
        .place_order(request(1, Some("acc-b")))
        .await
        .unwrap();
    r.router.get_order_status("B1").await.unwrap();
    assert_eq!(r.b.count("status:B1"), 1);
    assert!(matches!(
        r.router.get_order_status("none").await,
        Err(BrokerError::OrderNotFound(_))
    ));
    let solo = Scripted::new("S", "S1");
    let risk = SharedRiskEngine::new(RiskEngine::default());
    let router = router_with(vec![acct("only", &solo)], &risk).unwrap();
    router.get_order_status("whatever").await.unwrap();
    assert_eq!(solo.count("status"), 1);
}
