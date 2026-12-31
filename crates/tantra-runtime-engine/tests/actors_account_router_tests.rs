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
    BrokerError, BrokerExecutor, BrokerPosition, InMemoryOrderCorrelationStore, OrderSnapshot,
    PositionSide, Product,
};
use tantra_exec_router::BrokerCostModel;
#[path = "support/live_routing.rs"]
mod live_routing;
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
    positions: Mutex<Result<Vec<BrokerPosition>, String>>,
}

impl Scripted {
    fn new(name: &str, order_id: &str) -> Arc<Self> {
        Arc::new(Self {
            name: name.into(),
            order_id: order_id.into(),
            calls: Mutex::new(Vec::new()),
            place_error: Mutex::new(None),
            book: Mutex::new(Ok(Vec::new())),
            positions: Mutex::new(Ok(Vec::new())),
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
    async fn cancel_order(&self, req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        let order_id = req
            .order_id
            .as_ref()
            .map(|i| i.0.as_str())
            .unwrap_or_default();
        self.record(&format!("cancel:{order_id}"));
        Ok(())
    }
    async fn modify_order(
        &self,
        req: &tantra_core::ModifyRequest,
    ) -> Result<OrderAck, BrokerError> {
        let order_id = req
            .order_id
            .as_ref()
            .map(|i| i.0.as_str())
            .unwrap_or_default();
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
    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        self.record("positions");
        self.positions
            .lock()
            .unwrap()
            .clone()
            .map_err(BrokerError::Transport)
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
        route: live_routing::resilient_route_builder(BrokerCostModel::FlatFee { fee: 10.into() }),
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
    r.router.cancel_order(&cancel_req("A1")).await.unwrap();
    assert_eq!(r.a.count("cancel:A1"), 1);
    assert_eq!(r.b.count("cancel"), 0);
    let err = r.router.cancel_order(&cancel_req("ZZ")).await.unwrap_err();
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
    let err = r
        .router
        .cancel_order(&cancel_req("SAME"))
        .await
        .unwrap_err();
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
        .modify_order(&modify_req("A1", Quantity::from_u64(5)))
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
        .modify_order(&modify_req("A1", Quantity::from_u64(6)))
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
    assert_eq!(r.a.count("place"), 1);
    assert_eq!(r.a.count("modify"), 1);

    r.router.cancel_order(&cancel_req("A1")).await.unwrap();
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
        r.router.cancel_order(&cancel_req("B77")).await,
        Err(BrokerError::OrderNotFound(_))
    ));
    let found = r.router.find_by_client_order_id(uuid).await.unwrap();
    assert_eq!(found.unwrap().order_id, "B77");
    r.router.cancel_order(&cancel_req("B77")).await.unwrap();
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

// ---- exit check: how much of an order can close a held position ----

fn position(symbol: &str, product: Product, side: PositionSide, qty: u64) -> BrokerPosition {
    BrokerPosition {
        instrument: InstrumentId::try_new(Exchange::Nse, symbol).unwrap(),
        product,
        side,
        quantity: Quantity::from_u64(qty),
        average_price: Price::from_rupees("100.00").unwrap(),
        realized_pnl: None,
        last_price: None,
    }
}

fn working(side: OrderSide, qty: u64, filled: u64, status: OrderStatus) -> OrderSnapshot {
    let mut o = snapshot("W", Uuid::from_u128(99));
    o.side = side;
    o.quantity = Quantity::from_u64(qty);
    o.filled_quantity = Quantity::from_u64(filled);
    o.status = status;
    o
}

fn sell(n: u128, qty: u64) -> OrderRequest {
    let mut r = request(n, Some("acc-a"));
    r.side = OrderSide::Sell;
    r.quantity = Quantity::from_u64(qty);
    r
}

fn dec(n: u64) -> rust_decimal::Decimal {
    rust_decimal::Decimal::from(n)
}

#[tokio::test]
async fn closable_is_the_long_position_for_a_sell() {
    let r = rig("A1", "B1");
    *r.a.positions.lock().unwrap() = Ok(vec![position(
        "RELIANCE",
        Product::Delivery,
        PositionSide::Long,
        25,
    )]);
    assert_eq!(r.router.closable(&sell(1, 5)).await.unwrap(), dec(25));
}

#[tokio::test]
async fn closable_is_the_short_position_for_a_buy() {
    let r = rig("A1", "B1");
    *r.a.positions.lock().unwrap() = Ok(vec![
        position("RELIANCE", Product::Delivery, PositionSide::Short, 7),
        position("RELIANCE", Product::Delivery, PositionSide::Long, 40),
    ]);
    assert_eq!(
        r.router.closable(&request(1, Some("acc-a"))).await.unwrap(),
        dec(7)
    );
}

#[tokio::test]
async fn closable_ignores_other_product_and_other_instrument() {
    let r = rig("A1", "B1");
    *r.a.positions.lock().unwrap() = Ok(vec![
        position("RELIANCE", Product::Intraday, PositionSide::Long, 30),
        position("TCS", Product::Delivery, PositionSide::Long, 30),
    ]);
    assert_eq!(r.router.closable(&sell(1, 5)).await.unwrap(), dec(0));
}

#[tokio::test]
async fn closable_subtracts_unfilled_part_of_working_same_side_orders() {
    let r = rig("A1", "B1");
    *r.a.positions.lock().unwrap() = Ok(vec![position(
        "RELIANCE",
        Product::Delivery,
        PositionSide::Long,
        25,
    )]);
    *r.a.book.lock().unwrap() = Ok(vec![
        working(OrderSide::Sell, 10, 4, OrderStatus::PartiallyFilled),
        working(OrderSide::Sell, 8, 0, OrderStatus::New),
        working(OrderSide::Buy, 50, 0, OrderStatus::New),
        working(OrderSide::Sell, 9, 0, OrderStatus::Cancelled),
    ]);
    assert_eq!(r.router.closable(&sell(1, 5)).await.unwrap(), dec(11));
}

/// The order book is read before the positions, so an exit filling between the reads errs
/// on the safe side.
#[tokio::test]
async fn closable_reads_the_order_book_before_the_positions() {
    let r = rig("A1", "B1");
    r.router.closable(&sell(1, 5)).await.unwrap();
    let reads: Vec<String> =
        r.a.calls()
            .into_iter()
            .filter(|c| c == "book" || c == "positions")
            .collect();
    assert_eq!(reads, ["book", "positions"]);
}

#[tokio::test]
async fn closable_never_goes_below_zero() {
    let r = rig("A1", "B1");
    *r.a.positions.lock().unwrap() = Ok(vec![position(
        "RELIANCE",
        Product::Delivery,
        PositionSide::Long,
        5,
    )]);
    *r.a.book.lock().unwrap() = Ok(vec![working(OrderSide::Sell, 20, 0, OrderStatus::New)]);
    assert_eq!(r.router.closable(&sell(1, 5)).await.unwrap(), dec(0));
}

#[tokio::test]
async fn closable_refuses_unknown_or_missing_account_and_propagates_fetch_errors() {
    let r = rig("A1", "B1");
    for req in [request(1, None), request(2, Some("nobody"))] {
        let err = r.router.closable(&req).await.unwrap_err();
        assert!(matches!(err, BrokerError::InvalidRequest(_)), "{err:?}");
    }
    *r.a.positions.lock().unwrap() = Err("down".into());
    assert!(matches!(
        r.router.closable(&sell(1, 1)).await,
        Err(BrokerError::Transport(_))
    ));
    *r.a.positions.lock().unwrap() = Ok(Vec::new());
    *r.a.book.lock().unwrap() = Err("down".into());
    assert!(matches!(
        r.router.closable(&sell(1, 1)).await,
        Err(BrokerError::Transport(_))
    ));
}

fn trip_daily_loss(r: &Rig) {
    r.risk.with(|e| {
        let mut l = e.limits().clone();
        l.max_daily_loss = Some(dec(1000));
        e.set_limits(l);
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &tantra_core::AlgoId::new("ALGO-1"),
            chrono::Utc::now(),
        );
        e.record_pnl("ALGO-1", -dec(1000), Utc::now());
    });
}

#[tokio::test]
async fn daily_loss_halt_lets_a_closing_order_through_but_not_more() {
    let r = rig("A1", "B1");
    *r.a.positions.lock().unwrap() = Ok(vec![position(
        "RELIANCE",
        Product::Delivery,
        PositionSide::Long,
        10,
    )]);
    trip_daily_loss(&r);
    // Make the gate latch its halt.
    r.risk
        .with(|e| e.check_order(&sell(0, 1), Utc::now()).map_err(Box::new))
        .ok();
    assert!(r.risk.read(|e| e.global_halt_cause().is_some()));

    assert!(r.router.place_order(sell(1, 10)).await.is_ok());
    assert!(r.router.place_order(sell(2, 11)).await.is_err());
    // An opening order (a buy with no short position) is refused.
    assert!(
        r.router
            .place_order(request(3, Some("acc-a")))
            .await
            .is_err()
    );
    assert_eq!(r.a.count("place"), 1);
}

#[tokio::test]
async fn operator_halt_refuses_even_a_closing_order() {
    let r = rig("A1", "B1");
    *r.a.positions.lock().unwrap() = Ok(vec![position(
        "RELIANCE",
        Product::Delivery,
        PositionSide::Long,
        10,
    )]);
    r.risk
        .with(|e| e.halt_global("stop".to_string(), Utc::now()));
    assert!(r.router.place_order(sell(1, 5)).await.is_err());
    assert_eq!(r.a.count("place"), 0);
}

fn test_instrument() -> tantra_core::InstrumentId {
    tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "SBIN").unwrap()
}

fn cancel_req(order_id: &str) -> tantra_core::CancelRequest {
    tantra_exec_core::cancel_by_order_id(test_instrument(), order_id)
}

fn modify_req(order_id: &str, qty: Quantity) -> tantra_core::ModifyRequest {
    tantra_exec_core::modify_by_order_id(
        test_instrument(),
        tantra_core::AlgoId::new("algo"),
        order_id,
        None,
        Some(qty),
    )
}
