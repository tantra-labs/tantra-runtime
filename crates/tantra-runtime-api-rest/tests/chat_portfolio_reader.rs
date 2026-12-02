//! Caller scoping of the chat portfolio reader (docs/gaps/0040 item 3, plan 0014 A4).

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_agent_chat_tools::ports::error::PortError;
use tantra_agent_chat_tools::ports::portfolio::{
    AccountSummary, DateRange, OrderFilter, PortfolioReader, scoped_reader,
};
use tantra_agent_core::SessionId;
use tantra_core::{
    AccountId, Currency, Exchange, InstrumentId, Money, PortfolioMode, PortfolioPosition,
    PortfolioSource, PositionSide, Price, Quantity,
};
use tantra_ledger::TaxLot;
use tantra_ledger::portfolio::Product;
use tantra_ledger::repository::{OrderRecord, PositionRecord};
use tantra_runtime_api_rest::{
    CallerPortfolioReader, DEFAULT_USER_ID, FilePortfolioStore, PortfolioAccountRecord,
    PortfolioDocument, PortfolioHeldPosition, PortfolioRepository, SessionCallers,
};

fn id(sym: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, sym).unwrap()
}

struct MockLedger;

#[async_trait]
impl PortfolioReader for MockLedger {
    async fn accounts(&self) -> Result<Vec<AccountSummary>, PortError> {
        Ok(["rest-api", "rest-api:alice", "rest-api:bob"]
            .into_iter()
            .map(|a| AccountSummary {
                account_id: AccountId::new(a),
                algo_id: None,
                cash: Money::inr(dec!(1)),
                status: "active".into(),
                updated_at: DateTime::<Utc>::UNIX_EPOCH,
            })
            .collect())
    }
    async fn positions(&self, account: &AccountId) -> Result<Vec<PositionRecord>, PortError> {
        Ok(vec![PositionRecord {
            account_id: account.clone(),
            instrument: id("LEDGER"),
            side: PositionSide::Long,
            quantity: Quantity::try_new(dec!(1)).unwrap(),
            avg_price: Price::try_new(dec!(1)).unwrap(),
            realized_pnl: Money::zero_inr(),
            unrealized_pnl: Money::zero_inr(),
            lots: Vec::new(),
            updated_at: DateTime::<Utc>::UNIX_EPOCH,
        }])
    }
    async fn tax_lots(&self, _: &AccountId, _: &InstrumentId) -> Result<Vec<TaxLot>, PortError> {
        Ok(Vec::new())
    }
    async fn cash(&self, _: &AccountId) -> Result<Vec<Money>, PortError> {
        Ok(vec![Money::inr(dec!(1))])
    }
    async fn orders(&self, _: &AccountId, _: OrderFilter) -> Result<Vec<OrderRecord>, PortError> {
        Ok(Vec::new())
    }
    async fn realized_pnl(&self, _: &AccountId, _: DateRange) -> Result<Money, PortError> {
        Ok(Money::zero_inr())
    }
}

fn stored_doc() -> PortfolioDocument {
    PortfolioDocument {
        revision: 0,
        base_currency: Currency::Inr,
        accounts: vec![PortfolioAccountRecord {
            id: "main".into(),
            name: "main".into(),
            mode: PortfolioMode::Paper,
            source: PortfolioSource::Simulated,
            broker: None,
            currency: Currency::Inr,
            cash: Money::inr(dec!(2500)),
            leverage: Decimal::ONE,
            margin_used: Money::zero_inr(),
            margin_available: Money::zero_inr(),
            positions: vec![PortfolioHeldPosition {
                position: PortfolioPosition {
                    instrument: id("STORED"),
                    side: PositionSide::Long,
                    quantity: Quantity::try_new(dec!(5)).unwrap(),
                    avg_price: Price::try_new(dec!(100)).unwrap(),
                    unrealized_pnl: Money::zero_inr(),
                    realized_pnl: Money::inr(dec!(7)),
                },
                product: Product::Intraday,
                group_name: None,
                tags: vec![],
                strategy_id: None,
            }],
            greeks: None,
        }],
        trades: vec![],
        ..PortfolioDocument::default()
    }
}

struct Fixture {
    reader: Arc<dyn PortfolioReader>,
    callers: Arc<SessionCallers>,
    _dir: tempfile::TempDir,
}

async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let store = FilePortfolioStore::new(dir.path());
    store
        .put("alice", "pf1", 0, stored_doc(), Utc::now())
        .await
        .unwrap();
    let callers = Arc::new(SessionCallers::new());
    let reader: Arc<dyn PortfolioReader> = Arc::new(CallerPortfolioReader::new(
        Arc::new(MockLedger),
        Arc::clone(&callers),
        Some(Arc::new(store)),
    ));
    Fixture {
        reader,
        callers,
        _dir: dir,
    }
}

async fn session_for(f: &Fixture, caller: &str) -> Arc<dyn PortfolioReader> {
    let sid = SessionId::new_v4();
    assert!(f.callers.register(sid, caller).await);
    scoped_reader(&f.reader, Some(sid)).await.unwrap()
}

const STORED_ID: &str = "portfolio:pf1/main";

#[tokio::test]
async fn unscoped_and_unregistered_are_refused() {
    let f = fixture().await;
    let acct = AccountId::new("rest-api");
    assert!(f.reader.accounts().await.is_err());
    assert!(f.reader.positions(&acct).await.is_err());
    assert!(f.reader.cash(&acct).await.is_err());
    assert!(f.reader.scoped(None).await.is_err());
    assert!(f.reader.scoped(Some(SessionId::new_v4())).await.is_err());
    assert!(scoped_reader(&f.reader, None).await.is_err());
}

#[tokio::test]
async fn alice_sees_only_her_accounts() {
    let f = fixture().await;
    let r = session_for(&f, "alice").await;
    let mut ids: Vec<String> = r
        .accounts()
        .await
        .unwrap()
        .into_iter()
        .map(|a| a.account_id.as_str().to_owned())
        .collect();
    ids.sort();
    assert_eq!(ids, vec![STORED_ID.to_owned(), "rest-api:alice".to_owned()]);

    let stored = r.positions(&AccountId::new(STORED_ID)).await.unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].instrument, id("STORED"));
    assert_eq!(stored[0].account_id.as_str(), STORED_ID);

    let own = r
        .positions(&AccountId::new("rest-api:alice"))
        .await
        .unwrap();
    assert_eq!(own[0].instrument, id("LEDGER"));

    assert!(r.positions(&AccountId::new("rest-api:bob")).await.is_err());
    assert!(r.positions(&AccountId::new("rest-api")).await.is_err());
    assert!(r.cash(&AccountId::new("rest-api:bob")).await.is_err());
    assert!(
        r.positions(&AccountId::new("portfolio:nope/main"))
            .await
            .is_err()
    );

    let cash = r.cash(&AccountId::new(STORED_ID)).await.unwrap();
    assert_eq!(cash, vec![Money::inr(dec!(2500))]);

    // Stored documents keep no orders or lots: say so instead of answering "none".
    let stored = AccountId::new(STORED_ID);
    assert!(r.orders(&stored, OrderFilter::default()).await.is_err());
    let any = tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "AAA").unwrap();
    assert!(r.tax_lots(&stored, &any).await.is_err());
    // Malformed or foreign stored ids are refused.
    for bad in [
        "portfolio:pf1/",
        "portfolio:/main",
        "portfolio:../x/main",
        "portfolio:pf1",
    ] {
        assert!(r.cash(&AccountId::new(bad)).await.is_err(), "{bad}");
    }
}

#[tokio::test]
async fn default_user_sees_only_rest_api() {
    let f = fixture().await;
    let r = session_for(&f, DEFAULT_USER_ID).await;
    let ids: Vec<String> = r
        .accounts()
        .await
        .unwrap()
        .into_iter()
        .map(|a| a.account_id.as_str().to_owned())
        .collect();
    assert_eq!(ids, vec!["rest-api".to_owned()]);
}

#[tokio::test]
async fn realized_pnl_on_stored_account() {
    let f = fixture().await;
    let r = session_for(&f, "alice").await;
    let acct = AccountId::new(STORED_ID);
    let total = r.realized_pnl(&acct, DateRange::default()).await.unwrap();
    assert_eq!(total, Money::inr(dec!(7)));
    let ranged = DateRange {
        start: Some(Utc::now()),
        end: None,
    };
    assert!(r.realized_pnl(&acct, ranged).await.is_err());
}

#[tokio::test]
async fn session_callers_refcount_and_no_rebind() {
    let callers = SessionCallers::new();
    let sid = SessionId::new_v4();
    assert!(callers.register(sid, "alice").await);
    assert!(callers.register(sid, "alice").await);
    callers.unregister(sid).await;
    assert_eq!(callers.caller_of(sid).await.as_deref(), Some("alice"));
    callers.unregister(sid).await;
    assert_eq!(callers.caller_of(sid).await, None);

    assert!(callers.register(sid, "alice").await);
    assert!(!callers.register(sid, "bob").await);
    assert_eq!(callers.caller_of(sid).await.as_deref(), Some("alice"));
}
