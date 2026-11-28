//! Portfolio repository tests (plan 0014 A2): normalized SQL round-trip, revision CAS,
//! no-op re-put, caller isolation, limits and child-row replacement — SQLite in-memory.

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{
    Currency, Exchange, FillReport, InstrumentId, Money, OrderSide, PortfolioGreeks, PortfolioMode,
    PortfolioPosition, PortfolioSource, PositionSide, Price, Quantity,
};
use tantra_ledger::portfolio::Product;
use tantra_runtime_persistence::{
    Database, PortfolioAccountRecord, PortfolioDocument, PortfolioError, PortfolioHeldPosition,
    PortfolioRepository, SqlxPortfolioStore, migrate,
};

async fn store() -> (Database, SqlxPortfolioStore) {
    let db = Database::connect("sqlite::memory:").await.expect("connect");
    migrate(&db).await.expect("migrate");
    let store = SqlxPortfolioStore::new(&db);
    (db, store)
}

fn at() -> DateTime<Utc> {
    Utc.timestamp_opt(1_700_000_000, 0).single().unwrap()
}

fn held(
    sym: &str,
    side: PositionSide,
    qty: Decimal,
    avg: Decimal,
    product: Product,
    tags: &[&str],
) -> PortfolioHeldPosition {
    PortfolioHeldPosition {
        position: PortfolioPosition {
            instrument: InstrumentId::try_new(Exchange::Nse, sym).unwrap(),
            side,
            quantity: Quantity::try_new(qty).unwrap(),
            avg_price: Price::try_new(avg).unwrap(),
            unrealized_pnl: Money::inr(dec!(1.2500)),
            realized_pnl: Money::inr(dec!(-3)),
        },
        product,
        group_name: Some("Core".to_owned()),
        tags: tags.iter().map(|t| (*t).to_owned()).collect(),
        strategy_id: Some("s1".to_owned()),
    }
}

fn account(
    id: &str,
    broker: Option<&str>,
    positions: Vec<PortfolioHeldPosition>,
) -> PortfolioAccountRecord {
    PortfolioAccountRecord {
        id: id.to_owned(),
        name: format!("{id} name"),
        mode: PortfolioMode::Paper,
        source: if broker.is_some() {
            PortfolioSource::Broker
        } else {
            PortfolioSource::Simulated
        },
        broker: broker.map(str::to_owned),
        currency: Currency::Inr,
        cash: Money::inr(dec!(123.4500)),
        leverage: dec!(2.50),
        margin_used: Money::inr(dec!(10)),
        margin_available: Money::inr(dec!(90.100)),
        positions,
        greeks: broker.map(|_| PortfolioGreeks {
            delta: dec!(0.5000),
            gamma: dec!(0.01),
            theta: dec!(-1.25),
            vega: dec!(3),
        }),
    }
}

fn trade(fill_id: &str) -> FillReport {
    FillReport::new(
        fill_id,
        "BRK-1",
        uuid::Uuid::from_u128(u128::from(fill_id.as_bytes()[1])),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        Price::from_rupees("2850.50").unwrap(),
        Quantity::from_u64(10),
        "algo-1",
        at(),
        "default",
    )
}

fn sample() -> PortfolioDocument {
    PortfolioDocument {
        revision: 0,
        base_currency: Currency::Inr,
        accounts: vec![
            account(
                "main",
                Some("zerodha"),
                vec![
                    held(
                        "LONG",
                        PositionSide::Long,
                        dec!(10),
                        dec!(100.5000),
                        Product::Intraday,
                        &["a", "b"],
                    ),
                    held(
                        "SHORT",
                        PositionSide::Short,
                        dec!(4),
                        dec!(50),
                        Product::Delivery,
                        &[],
                    ),
                ],
            ),
            // A lot in the second account too, so the full-document equality below catches
            // lots routed to the wrong account ordinal.
            account(
                "paper",
                None,
                vec![held(
                    "PAPERLOT",
                    PositionSide::Long,
                    dec!(7),
                    dec!(12.25),
                    Product::CoverOrder,
                    &["p"],
                )],
            ),
        ],
        trades: vec![trade("f1"), trade("f2")],
    }
}

#[tokio::test]
async fn get_returns_default_at_revision_zero() {
    let (_db, store) = store().await;
    let doc = store.get("alice").await.unwrap();
    assert_eq!(doc, PortfolioDocument::default());
    assert_eq!(doc.revision, 0);
}

#[tokio::test]
async fn put_then_get_round_trips_with_scale() {
    let (_db, store) = store().await;
    let put = store.put("alice", 0, sample(), at()).await.unwrap();
    assert_eq!(put.revision, 1);
    let got = store.get("alice").await.unwrap();
    assert_eq!(got, put);
    let mut expected = sample();
    expected.revision = 1;
    assert_eq!(got, expected);
    assert_eq!(got.accounts[0].cash.amount().to_string(), "123.4500");
    assert_eq!(got.accounts[0].leverage.to_string(), "2.50");
    assert_eq!(
        got.accounts[0].positions[0]
            .position
            .avg_price
            .value()
            .to_string(),
        "100.5000"
    );
    assert_eq!(got.accounts[0].positions[0].tags, vec!["a", "b"]);
    assert_eq!(got.accounts[0].positions[1].product, Product::Delivery);
    assert_eq!(got.trades.len(), 2);
}

#[tokio::test]
async fn nonzero_revision_on_missing_row_conflicts() {
    let (_db, store) = store().await;
    let err = store.put("alice", 3, sample(), at()).await.unwrap_err();
    assert!(matches!(
        err,
        PortfolioError::RevisionConflict {
            expected: 3,
            current: 0
        }
    ));
    assert_eq!(store.get("alice").await.unwrap().revision, 0);
}

#[tokio::test]
async fn stale_revision_conflicts() {
    let (_db, store) = store().await;
    store.put("alice", 0, sample(), at()).await.unwrap();
    let err = store.put("alice", 0, sample(), at()).await.unwrap_err();
    assert!(matches!(
        err,
        PortfolioError::RevisionConflict {
            expected: 0,
            current: 1
        }
    ));
}

#[tokio::test]
async fn identical_reput_keeps_revision() {
    let (_db, store) = store().await;
    store.put("alice", 0, sample(), at()).await.unwrap();
    let again = store.put("alice", 1, sample(), at()).await.unwrap();
    assert_eq!(again.revision, 1);
    let mut changed = sample();
    changed.accounts.pop();
    let next = store.put("alice", 1, changed, at()).await.unwrap();
    assert_eq!(next.revision, 2);
}

#[tokio::test]
async fn callers_are_isolated() {
    let (_db, store) = store().await;
    store.put("alice", 0, sample(), at()).await.unwrap();
    let bob = store.get("bob").await.unwrap();
    assert_eq!(bob, PortfolioDocument::default());
    // bob can create his own at revision 0.
    assert_eq!(
        store.put("bob", 0, sample(), at()).await.unwrap().revision,
        1
    );
}

#[tokio::test]
async fn invalid_user_id_is_rejected() {
    let (_db, store) = store().await;
    assert!(matches!(
        store.get("../x").await,
        Err(PortfolioError::InvalidUserId)
    ));
    assert!(matches!(
        store.put("../x", 0, sample(), at()).await,
        Err(PortfolioError::InvalidUserId)
    ));
}

#[tokio::test]
async fn too_many_accounts_is_too_large() {
    let (_db, store) = store().await;
    let doc = PortfolioDocument {
        accounts: (0..101)
            .map(|i| account(&format!("a{i}"), None, vec![]))
            .collect(),
        ..PortfolioDocument::default()
    };
    let err = store.put("alice", 0, doc, at()).await.unwrap_err();
    assert!(matches!(err, PortfolioError::TooLarge { .. }));
    assert_eq!(store.get("alice").await.unwrap().revision, 0);
}

#[tokio::test]
async fn shrinking_put_removes_child_rows() {
    let (db, store) = store().await;
    store.put("alice", 0, sample(), at()).await.unwrap();
    let mut smaller = sample();
    smaller.accounts.truncate(1);
    smaller.accounts[0].positions.truncate(1);
    smaller.trades.truncate(1);
    store.put("alice", 1, smaller.clone(), at()).await.unwrap();
    let got = store.get("alice").await.unwrap();
    assert_eq!(got.accounts.len(), 1);
    assert_eq!(got.accounts[0].positions.len(), 1);
    assert_eq!(got.trades.len(), 1);
    let Database::Sqlite(pool) = &db else {
        panic!("sqlite expected")
    };
    for (table, want) in [
        ("portfolio_accounts", 1_i64),
        ("portfolio_tax_lots", 1),
        ("portfolio_trades", 1),
    ] {
        let n: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(n, want, "{table}");
    }
}
