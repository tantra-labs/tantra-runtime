//! The NDJSON ticks file is exact: decimals in, the same decimals out (plan 0009).

use rust_decimal_macros::dec;
use tantra_core::{Exchange, InstrumentId, Price, Quantity};
use tantra_runtime_engine::runtime::market_feed::ParquetTickStore;
use tantra_runtime_engine::runtime::market_feed::ports::{StoreTickRequest, TickReader};
use tantra_runtime_engine::runtime::ticks_file::{import_ticks_ndjson, parse_ticks_ndjson};

const HEAD: &str = r#"{"honba_ticks":1}"#;
const QUOTE: &str = r#"{"kind":"quote","symbol":"TCS","exchange":"NSE","ts_event":100,"bid_price":99.9,"ask_price":100.1,"bid_size":0.05,"ask_size":1500.1}"#;
const TRADE: &str = r#"{"kind":"trade","symbol":"TCS","exchange":"NSE","ts_event":150,"price":100.1,"size":50,"aggressor":"buyer","trade_id":"T-1"}"#;

fn tcs() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "TCS").unwrap()
}

fn px(d: rust_decimal::Decimal) -> Price {
    Price::try_new(d).unwrap()
}

fn qty(d: rust_decimal::Decimal) -> Quantity {
    Quantity::try_new(d).unwrap()
}

async fn assert_exact(reader: &dyn TickReader) {
    let req = StoreTickRequest::new(tcs(), None, None).unwrap();
    let quotes = reader.read_quotes(&req).await.unwrap();
    let trades = reader.read_trades(&req).await.unwrap();
    assert_eq!(quotes.len(), 1);
    assert_eq!(quotes[0].bid_price(), px(dec!(99.9)));
    assert_eq!(quotes[0].ask_price(), px(dec!(100.1)));
    assert_eq!(quotes[0].bid_size(), qty(dec!(0.05)));
    assert_eq!(quotes[0].ask_size(), qty(dec!(1500.1)));
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].price(), px(dec!(100.1)));
    assert_eq!(trades[0].size(), qty(dec!(50)));
}

fn err(text: &str) -> String {
    format!(
        "{:#}",
        parse_ticks_ndjson(text).expect_err("expected an error")
    )
}

#[tokio::test]
async fn parsed_ticks_hold_the_exact_decimals() {
    let reader = parse_ticks_ndjson(&format!("{HEAD}\n{QUOTE}\n{TRADE}\n")).unwrap();
    assert_exact(&reader).await;
}

#[tokio::test]
async fn imported_ticks_read_back_from_parquet_with_the_same_decimals() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ticks.ndjson");
    std::fs::write(&file, format!("{HEAD}\n{QUOTE}\n{TRADE}\n")).unwrap();
    let out = dir.path().join("out");
    let (quotes, trades) = import_ticks_ndjson(&file, &out).unwrap();
    assert_eq!((quotes, trades), (1, 1));
    let store = ParquetTickStore::open(&out).unwrap();
    assert_exact(&store).await;
}

#[test]
fn a_negative_price_is_refused_with_its_line_number() {
    let quote = QUOTE.replace("\"bid_price\":99.9", "\"bid_price\":-99.9");
    let e = err(&format!("{HEAD}\n{quote}\n"));
    assert!(e.contains("line 2") && e.contains("invalid quote"), "{e}");
    let trade = TRADE.replace("\"price\":100.1", "\"price\":-100.1");
    let e = err(&format!("{HEAD}\n{QUOTE}\n{trade}\n"));
    assert!(e.contains("line 3") && e.contains("invalid trade"), "{e}");
}

#[test]
fn a_crossed_quote_is_refused_with_its_line_number() {
    let quote = QUOTE
        .replace("\"bid_price\":99.9", "\"bid_price\":101")
        .replace("\"ask_price\":100.1", "\"ask_price\":100");
    let e = err(&format!("{HEAD}\n{quote}\n"));
    assert!(e.contains("line 2") && e.contains("invalid quote"), "{e}");
}
