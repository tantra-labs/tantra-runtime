//! Live risk-gate reference loader (tantra-runtime gap 0039): price bands and freeze limits from
//! the lakehouse root reach the shared gate.

use rust_decimal_macros::dec;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use parquet::arrow::arrow_writer::ArrowWriter;
use tantra_core::{
    Currency, Exchange, InstrumentId, InstrumentKind, OrderRequest, OrderSide, OrderType, Quantity,
};
use tantra_risk::RiskStrictness;
use tantra_runtime_server::AppState;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::risk_reference::trade_date_ist;

const ALGO: &str = "t";
/// 2026-01-05 (Date32 days since epoch) and its publish time 2026-01-05T08:00Z.
const D1: i32 = 20_458;
const AS_OF_MICROS: i64 = 1_767_600_000_000_000;

fn day(d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 1, d).unwrap()
}

fn state(root: Option<&Path>) -> AppState {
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
    let s = AppState::from_reader(DatasetReader::new(dataset, vec![instrument]));
    match root {
        Some(r) => s.with_lakehouse_root(r),
        None => s,
    }
}

fn dec128(values: Vec<i128>) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(18, 4)
            .unwrap(),
    )
}

fn opt_dec128(values: Vec<Option<i128>>) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(18, 4)
            .unwrap(),
    )
}

/// Writes `{root}/instruments/{file_date}.parquet` with `(symbol, freeze_qty_scaled)` rows.
fn write_instruments(root: &Path, file_date: &str, rows: &[(&str, i128)]) {
    let dir = root.join("instruments");
    std::fs::create_dir_all(&dir).unwrap();
    let strings = |values: Vec<Option<&str>>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    let schema = Arc::new(tantra_market_store::snapshot_schema());
    let columns: Vec<ArrayRef> = vec![
        strings(rows.iter().map(|(sym, _)| Some(*sym)).collect()),
        strings(rows.iter().map(|_| Some("NSE")).collect()),
        strings(rows.iter().map(|_| Some("equity")).collect()),
        strings(rows.iter().map(|_| Some("INR")).collect()),
        opt_dec128(rows.iter().map(|_| Some(10_000)).collect()), // 1.0000
        opt_dec128(rows.iter().map(|_| Some(500)).collect()),    // 0.0500
        opt_dec128(rows.iter().map(|(_, freeze)| Some(*freeze)).collect()),
        strings(rows.iter().map(|_| None).collect()),
        opt_dec128(rows.iter().map(|_| None).collect()),
        strings(rows.iter().map(|_| None).collect()),
        strings(rows.iter().map(|_| None).collect()),
        strings(rows.iter().map(|_| None).collect()),
        strings(rows.iter().map(|_| None).collect()), // isin
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let file = std::fs::File::create(dir.join(format!("{file_date}.parquet"))).unwrap();
    let mut w = ArrowWriter::try_new(file, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

/// Writes `price_bands/{file_date}.parquet` with one RELIANCE EQ row for `D1`.
fn write_bands(root: &Path, file_date: &str) {
    let d = DataType::Decimal128(18, 4);
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("series", DataType::Utf8, false),
        Field::new("exchange", DataType::Utf8, false),
        Field::new("trade_date", DataType::Date32, false),
        Field::new("reference_price", d.clone(), false),
        Field::new("band_pct", d.clone(), false),
        Field::new("lower", d.clone(), false),
        Field::new("upper", d, false),
        Field::new("band_kind", DataType::Utf8, false),
        Field::new(
            "as_of",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["RELIANCE"])),
            Arc::new(StringArray::from(vec!["EQ"])),
            Arc::new(StringArray::from(vec!["NSE"])),
            Arc::new(Date32Array::from(vec![D1])),
            dec128(vec![10_000_000]),
            dec128(vec![500]),
            dec128(vec![9_500_000]),
            dec128(vec![10_500_000]),
            Arc::new(StringArray::from(vec!["fixed"])),
            Arc::new(TimestampMicrosecondArray::from(vec![AS_OF_MICROS]).with_timezone("UTC")),
        ],
    )
    .unwrap();
    std::fs::create_dir_all(root.join("price_bands")).unwrap();
    let file = std::fs::File::create(
        root.join("price_bands")
            .join(format!("{file_date}.parquet")),
    )
    .unwrap();
    let mut w = ArrowWriter::try_new(file, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
}

fn reliance() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap()
}

#[tokio::test]
async fn loads_bands_and_reports_counts() {
    let dir = tempfile::tempdir().unwrap();
    write_bands(dir.path(), "2026-01-05");
    let s = state(Some(dir.path()));
    let report = s.load_risk_reference(day(5)).await.unwrap().unwrap();
    assert_eq!(report.trade_date, day(5));
    assert_eq!(report.bands_loaded, 1);
    assert_eq!(report.bands_skipped, 0);
    assert_eq!(s.risk_engine.status().price_bands_loaded, 1);
}

#[tokio::test]
async fn falls_back_to_a_previous_day_and_tolerates_empty() {
    let dir = tempfile::tempdir().unwrap();
    write_bands(dir.path(), "2026-01-05");
    let s = state(Some(dir.path()));
    let report = s.load_risk_reference(day(8)).await.unwrap().unwrap();
    assert_eq!(report.bands_loaded, 1, "3 days back is within the window");

    let empty = tempfile::tempdir().unwrap();
    let s = state(Some(empty.path()));
    let report = s.load_risk_reference(day(8)).await.unwrap().unwrap();
    assert_eq!(report.bands_loaded, 0);
    assert_eq!(s.risk_engine.status().price_bands_loaded, 0);
}

#[tokio::test]
async fn is_none_without_a_lakehouse_root() {
    let s = state(None);
    assert_eq!(s.load_risk_reference(day(5)).await.unwrap(), None);
}

#[tokio::test]
async fn a_loaded_freeze_limit_never_raises_a_smaller_configured_one() {
    let dir = tempfile::tempdir().unwrap();
    write_instruments(
        dir.path(),
        "2026-01-05",
        &[("RELIANCE", 5_000_000), ("INFY", 5_000_000)], // 500.0000
    );
    let s = state(Some(dir.path()));
    let reliance_id = reliance();
    let infy_id = InstrumentId::try_new(Exchange::Nse, "INFY").unwrap();
    s.risk_engine.with(|e| {
        e.set_freeze_limit(reliance_id.clone(), Quantity::from_u64(10));
        e.set_freeze_limit(infy_id.clone(), Quantity::from_u64(1_000));
    });
    let report = s.load_risk_reference(day(5)).await.unwrap().unwrap();
    assert_eq!(report.freeze_limits_loaded, 1);
    let (reliance_kept, infy_tightened) = s.risk_engine.read(|e| {
        (
            e.limits().freeze_limits.get(&reliance_id).copied(),
            e.limits().freeze_limits.get(&infy_id).copied(),
        )
    });
    assert_eq!(
        reliance_kept,
        Some(Quantity::from_u64(10)),
        "larger loaded freeze (500) must not raise smaller configured (10)"
    );
    assert_eq!(
        infy_tightened,
        Some(Quantity::from_u64(500)),
        "smaller loaded freeze (500) must tighten larger configured (1000)"
    );
}

fn market_order(id: &InstrumentId) -> OrderRequest {
    OrderRequest::with_id(
        uuid::Uuid::from_u128(1),
        id.clone(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(1),
        ALGO,
    )
}

/// The refusal's debug text, or `None` when admitted (keeps the large `Err` out of closures).
fn refusal_of(
    e: &mut tantra_risk::RiskEngine,
    order: &OrderRequest,
    now: DateTime<Utc>,
) -> Option<String> {
    e.check_order(order, now).err().map(|r| format!("{r:?}"))
}

#[tokio::test]
async fn fail_closed_refuses_before_the_loader_and_admits_after() {
    let dir = tempfile::tempdir().unwrap();
    write_bands(dir.path(), "2026-01-05");
    let s = state(Some(dir.path()));
    s.risk_engine.with(|e| {
        let mut l = e.limits().clone();
        l.strictness = RiskStrictness::FailClosed;
        l.price_collar_bps = Some(1_000);
        l.max_reference_age_ms = Some(24 * 3_600_000);
        e.set_limits(l);
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &tantra_core::AlgoId::new(ALGO),
            chrono::Utc::now(),
        );
    });
    let id = reliance();
    let now: DateTime<Utc> = Utc.with_ymd_and_hms(2026, 1, 5, 9, 0, 0).unwrap();
    let before = s
        .risk_engine
        .with(|e| refusal_of(e, &market_order(&id), now));
    assert!(
        before
            .as_deref()
            .is_some_and(|r| r.contains("MissingReferenceData")),
        "{before:?}"
    );
    s.load_risk_reference(day(5)).await.unwrap();
    let after = s
        .risk_engine
        .with(|e| refusal_of(e, &market_order(&id), now));
    assert!(after.is_none(), "{after:?}");
}

#[test]
fn trade_date_ist_rolls_over_at_1830_utc() {
    let before = Utc.with_ymd_and_hms(2026, 1, 5, 18, 29, 59).unwrap();
    let after = Utc.with_ymd_and_hms(2026, 1, 5, 18, 30, 0).unwrap();
    assert_eq!(trade_date_ist(before), day(5));
    assert_eq!(trade_date_ist(after), day(6));
}
