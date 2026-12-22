//! Portfolio repository tests (plan 0014 A2): normalized SQL round-trip, revision CAS,
//! no-op re-put, caller isolation, limits and child-row replacement — SQLite in-memory.

mod support;

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{
    Currency, Exchange, FillReport, InstrumentId, Money, OrderSide, OrderStatus, OrderType,
    PortfolioGreeks, PortfolioMode, PortfolioPosition, PortfolioSource, PositionSide, Price,
    Quantity,
};
use tantra_ledger::portfolio::Product;
use tantra_runtime_persistence::{
    CashEntryKind, CashLedgerEntry, DEFAULT_PORTFOLIO_ID, Database, MAX_PORTFOLIOS_PER_USER,
    ManualOrderRecord, PortfolioAccountRecord, PortfolioDocument, PortfolioDocumentMeta,
    PortfolioError, PortfolioHeldPosition, PortfolioRepository, SqlxPortfolioStore, TargetWeight,
    check_counts, migrate,
};

async fn store() -> (Database, SqlxPortfolioStore) {
    let db = support::test_db().await;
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
        ..PortfolioDocument::default()
    }
}

#[tokio::test]
async fn get_returns_default_at_revision_zero() {
    let (_db, store) = store().await;
    let doc = store.get("alice", DEFAULT_PORTFOLIO_ID).await.unwrap();
    assert_eq!(doc, PortfolioDocument::default());
    assert_eq!(doc.revision, 0);
}

#[tokio::test]
async fn put_then_get_round_trips_with_scale() {
    let (_db, store) = store().await;
    let put = store
        .put("alice", DEFAULT_PORTFOLIO_ID, 0, sample(), at())
        .await
        .unwrap();
    assert_eq!(put.revision, 1);
    let got = store.get("alice", DEFAULT_PORTFOLIO_ID).await.unwrap();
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
    let err = store
        .put("alice", DEFAULT_PORTFOLIO_ID, 3, sample(), at())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        PortfolioError::RevisionConflict {
            expected: 3,
            current: 0
        }
    ));
    assert_eq!(
        store
            .get("alice", DEFAULT_PORTFOLIO_ID)
            .await
            .unwrap()
            .revision,
        0
    );
}

#[tokio::test]
async fn stale_revision_conflicts() {
    let (_db, store) = store().await;
    store
        .put("alice", DEFAULT_PORTFOLIO_ID, 0, sample(), at())
        .await
        .unwrap();
    let err = store
        .put("alice", DEFAULT_PORTFOLIO_ID, 0, sample(), at())
        .await
        .unwrap_err();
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
    store
        .put("alice", DEFAULT_PORTFOLIO_ID, 0, sample(), at())
        .await
        .unwrap();
    let again = store
        .put("alice", DEFAULT_PORTFOLIO_ID, 1, sample(), at())
        .await
        .unwrap();
    assert_eq!(again.revision, 1);
    let mut changed = sample();
    changed.accounts.pop();
    let next = store
        .put("alice", DEFAULT_PORTFOLIO_ID, 1, changed, at())
        .await
        .unwrap();
    assert_eq!(next.revision, 2);
}

#[tokio::test]
async fn callers_are_isolated() {
    let (_db, store) = store().await;
    store
        .put("alice", DEFAULT_PORTFOLIO_ID, 0, sample(), at())
        .await
        .unwrap();
    let bob = store.get("bob", DEFAULT_PORTFOLIO_ID).await.unwrap();
    assert_eq!(bob, PortfolioDocument::default());
    // bob can create his own at revision 0.
    assert_eq!(
        store
            .put("bob", DEFAULT_PORTFOLIO_ID, 0, sample(), at())
            .await
            .unwrap()
            .revision,
        1
    );
}

#[tokio::test]
async fn invalid_user_id_is_rejected() {
    let (_db, store) = store().await;
    assert!(matches!(
        store.get("../x", DEFAULT_PORTFOLIO_ID).await,
        Err(PortfolioError::InvalidUserId)
    ));
    assert!(matches!(
        store
            .put("../x", DEFAULT_PORTFOLIO_ID, 0, sample(), at())
            .await,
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
    let err = store
        .put("alice", DEFAULT_PORTFOLIO_ID, 0, doc, at())
        .await
        .unwrap_err();
    assert!(matches!(err, PortfolioError::TooLarge { .. }));
    assert_eq!(
        store
            .get("alice", DEFAULT_PORTFOLIO_ID)
            .await
            .unwrap()
            .revision,
        0
    );
}

#[tokio::test]
async fn shrinking_put_removes_child_rows() {
    let (db, store) = store().await;
    store
        .put("alice", DEFAULT_PORTFOLIO_ID, 0, sample(), at())
        .await
        .unwrap();
    let mut smaller = sample();
    smaller.accounts.truncate(1);
    smaller.accounts[0].positions.truncate(1);
    smaller.trades.truncate(1);
    store
        .put("alice", DEFAULT_PORTFOLIO_ID, 1, smaller.clone(), at())
        .await
        .unwrap();
    let got = store.get("alice", DEFAULT_PORTFOLIO_ID).await.unwrap();
    assert_eq!(got.accounts.len(), 1);
    assert_eq!(got.accounts[0].positions.len(), 1);
    assert_eq!(got.trades.len(), 1);
    for (table, want) in [
        ("portfolio_accounts", 1_i64),
        ("portfolio_tax_lots", 1),
        ("portfolio_trades", 1),
    ] {
        let sql = format!("SELECT COUNT(*) FROM {table}");
        let n: i64 = match &db {
            Database::Postgres(pool) => sqlx::query_scalar(&sql).fetch_one(pool).await.unwrap(),
            Database::Sqlite(pool) => sqlx::query_scalar(&sql).fetch_one(pool).await.unwrap(),
        };
        assert_eq!(n, want, "{table}");
    }
}

#[tokio::test]
async fn portfolios_of_one_user_are_independent_and_listed_sorted() {
    let (_db, store) = store().await;
    store.put("alice", "zeta", 0, sample(), at()).await.unwrap();
    store.put("alice", "core", 0, sample(), at()).await.unwrap();
    let mut changed = sample();
    changed.trades.clear();
    store.put("alice", "core", 1, changed, at()).await.unwrap();
    assert_eq!(store.get("alice", "zeta").await.unwrap().revision, 1);
    assert_eq!(store.get("alice", "core").await.unwrap().revision, 2);
    assert_eq!(
        store
            .get("alice", DEFAULT_PORTFOLIO_ID)
            .await
            .unwrap()
            .revision,
        0
    );
    let list = store.list("alice").await.unwrap();
    let got: Vec<(&str, u64)> = list
        .iter()
        .map(|m| (m.portfolio_id.as_str(), m.revision))
        .collect();
    assert_eq!(got, vec![("core", 2), ("zeta", 1)]);
    assert!(store.list("bob").await.unwrap().is_empty());
}

#[tokio::test]
async fn delete_removes_portfolio_and_children() {
    let (db, store) = store().await;
    store.put("alice", "core", 0, sample(), at()).await.unwrap();
    store
        .put("alice", "other", 0, sample(), at())
        .await
        .unwrap();
    store.delete("alice", "core", 1).await.unwrap();
    assert_eq!(store.get("alice", "core").await.unwrap().revision, 0);
    let ids: Vec<String> = store
        .list("alice")
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.portfolio_id)
        .collect();
    assert_eq!(ids, vec!["other".to_owned()]);
    assert_eq!(store.get("alice", "other").await.unwrap().revision, 1);
    let _ = db;
}

#[tokio::test]
async fn delete_stale_revision_conflicts_and_missing_is_not_found() {
    let (_db, store) = store().await;
    store.put("alice", "core", 0, sample(), at()).await.unwrap();
    assert!(matches!(
        store.delete("alice", "core", 0).await,
        Err(PortfolioError::RevisionConflict {
            expected: 0,
            current: 1
        })
    ));
    assert!(matches!(
        store.delete("alice", "nope", 0).await,
        Err(PortfolioError::NotFound)
    ));
}

#[tokio::test]
async fn invalid_portfolio_id_is_rejected() {
    let (_db, store) = store().await;
    assert!(matches!(
        store.get("alice", "a.b").await,
        Err(PortfolioError::InvalidPortfolioId)
    ));
    assert!(matches!(
        store.put("alice", "a.b", 0, sample(), at()).await,
        Err(PortfolioError::InvalidPortfolioId)
    ));
    assert!(matches!(
        store.delete("alice", "", 0).await,
        Err(PortfolioError::InvalidPortfolioId)
    ));
}

#[tokio::test]
async fn portfolio_count_is_limited_per_user() {
    let (_db, store) = store().await;
    for i in 0..MAX_PORTFOLIOS_PER_USER {
        store
            .put("alice", &format!("p{i}"), 0, sample(), at())
            .await
            .unwrap();
    }
    let err = store
        .put("alice", "extra", 0, sample(), at())
        .await
        .unwrap_err();
    assert!(matches!(err, PortfolioError::TooLarge { .. }), "{err:?}");
    let mut changed = sample();
    changed.trades.clear();
    store.put("alice", "p0", 1, changed, at()).await.unwrap();
    store.put("bob", "extra", 0, sample(), at()).await.unwrap();
}

fn extras_doc() -> PortfolioDocument {
    let inst = |s: &str| InstrumentId::try_new(Exchange::Nse, s).unwrap();
    let day = |d: u32| chrono::NaiveDate::from_ymd_opt(2026, 11, d).unwrap();
    PortfolioDocument {
        meta: PortfolioDocumentMeta {
            name: "Growth".to_owned(),
            workspace_id: Some("ws1".to_owned()),
            description: Some("long term".to_owned()),
            kind: Some("paper".to_owned()),
            benchmark: Some("NIFTY50".to_owned()),
            risk_profile_id: Some("rp1".to_owned()),
            starting_capital: Some(dec!(100000.00)),
            fractional_units: true,
            target_weights: vec![TargetWeight {
                instrument: inst("INFY"),
                weight_pct: dec!(12.50),
            }],
        },
        cash_ledger: vec![
            CashLedgerEntry {
                id: "c1".to_owned(),
                date: day(1),
                kind: CashEntryKind::Deposit,
                instrument: None,
                amount: dec!(5000.00),
                note: Some("seed".to_owned()),
            },
            CashLedgerEntry {
                id: "c2".to_owned(),
                date: day(2),
                kind: CashEntryKind::Dividend,
                instrument: Some(inst("INFY")),
                amount: dec!(42.50),
                note: None,
            },
        ],
        orders: vec![
            ManualOrderRecord {
                id: "o1".to_owned(),
                instrument: inst("INFY"),
                side: OrderSide::Buy,
                order_type: OrderType::Limit(Price::try_new(dec!(1500.50)).unwrap()),
                quantity: Quantity::try_new(dec!(3)).unwrap(),
                status: OrderStatus::New,
                created_on: day(3),
                filled_on: None,
                filled_price: None,
            },
            ManualOrderRecord {
                id: "o2".to_owned(),
                instrument: inst("TCS"),
                side: OrderSide::Sell,
                order_type: OrderType::Market,
                quantity: Quantity::try_new(dec!(1.5)).unwrap(),
                status: OrderStatus::Filled,
                created_on: day(4),
                filled_on: Some(day(5)),
                filled_price: Some(Price::try_new(dec!(3900.25)).unwrap()),
            },
        ],
        ..PortfolioDocument::default()
    }
}

#[tokio::test]
async fn extras_round_trip_and_list_shows_name() {
    let (_db, store) = store().await;
    let put = store
        .put("alice", "growth", 0, extras_doc(), at())
        .await
        .unwrap();
    let got = store.get("alice", "growth").await.unwrap();
    assert_eq!(got, put);
    assert_eq!(got.meta, extras_doc().meta);
    assert_eq!(got.cash_ledger, extras_doc().cash_ledger);
    assert_eq!(got.orders, extras_doc().orders);
    assert_eq!(got.meta.starting_capital.unwrap().to_string(), "100000.00");
    let metas = store.list("alice").await.unwrap();
    assert_eq!(metas.len(), 1);
    assert_eq!(metas[0].name, "Growth");
    assert_eq!(metas[0].workspace_id.as_deref(), Some("ws1"));
}

#[tokio::test]
async fn extras_update_replaces_rows_and_meta() {
    let (_db, store) = store().await;
    let first = store
        .put("alice", "growth", 0, extras_doc(), at())
        .await
        .unwrap();
    let mut second = extras_doc();
    second.revision = first.revision;
    second.meta.name = "Growth v2".to_owned();
    second.cash_ledger.truncate(1);
    second.orders[0].status = OrderStatus::Cancelled;
    second.orders.truncate(1);
    let stored = store
        .put("alice", "growth", first.revision, second.clone(), at())
        .await
        .unwrap();
    let got = store.get("alice", "growth").await.unwrap();
    assert_eq!(got, stored);
    assert_eq!(got.meta.name, "Growth v2");
    assert_eq!(got.cash_ledger, second.cash_ledger);
    assert_eq!(got.orders, second.orders);
    let metas = store.list("alice").await.unwrap();
    assert_eq!(metas.len(), 1);
    assert_eq!(metas[0].name, "Growth v2");
}

#[test]
fn check_counts_rejects_bad_cash_amount_and_long_name() {
    let mut doc = extras_doc();
    doc.cash_ledger[0].amount = dec!(0);
    assert!(matches!(
        check_counts(&doc),
        Err(PortfolioError::Invalid { .. })
    ));
    let mut doc = extras_doc();
    doc.orders[0].id = String::new();
    assert!(matches!(
        check_counts(&doc),
        Err(PortfolioError::Invalid { .. })
    ));
    let mut doc = extras_doc();
    doc.meta.name = "x".repeat(129);
    assert!(matches!(
        check_counts(&doc),
        Err(PortfolioError::TooLarge { .. })
    ));
    assert!(check_counts(&extras_doc()).is_ok());
}

#[test]
fn legacy_document_json_gets_extras_defaults() {
    let doc: PortfolioDocument =
        serde_json::from_str(r#"{"revision":0,"base_currency":"Inr","accounts":[],"trades":[]}"#)
            .unwrap();
    assert_eq!(doc.meta, PortfolioDocumentMeta::default());
    assert!(doc.cash_ledger.is_empty());
    assert!(doc.orders.is_empty());
}

#[tokio::test]
async fn holdings_round_trip_high_precision_exactly() {
    let (_db, store) = store().await;
    let mut doc = sample();
    doc.accounts[0].positions[0].position.quantity =
        Quantity::try_new(dec!(123456789.123456789)).unwrap();
    doc.accounts[0].positions[0].position.avg_price = Price::try_new(dec!(1.10)).unwrap();
    doc.accounts[0].positions[0].position.unrealized_pnl = Money::inr(dec!(0.000000001));
    store
        .put("alice", DEFAULT_PORTFOLIO_ID, 0, doc, at())
        .await
        .unwrap();
    let got = store.get("alice", DEFAULT_PORTFOLIO_ID).await.unwrap();
    let p = &got.accounts[0].positions[0].position;
    assert_eq!(p.quantity.value().to_string(), "123456789.123456789");
    assert_eq!(p.avg_price.value().to_string(), "1.10");
    assert_eq!(p.unrealized_pnl.amount().to_string(), "0.000000001");
}
