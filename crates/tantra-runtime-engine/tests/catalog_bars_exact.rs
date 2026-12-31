//! A price stored in a catalog column reaches the bar exactly (plan 0008): 100.1 is 100.1, and a
//! row that is not a valid bar is left out rather than repaired.

use arrow::array::{Float64Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use rust_decimal_macros::dec;
use std::fs;
use std::sync::Arc;

use tantra_core::{Exchange, InstrumentId};
use tantra_runtime_engine::runtime::catalog::load_catalog;
use tantra_runtime_engine::runtime::market_feed::ports::{BarReader, StoreBarRequest};
use tantra_runtime_engine::runtime::market_feed::wire::{
    BarAggregation, BarSpecification, PriceType,
};

const DAY_NANOS: i64 = 86_400_000_000_000;

#[tokio::test]
async fn catalog_bars_carry_exact_decimals_and_skip_invalid_rows() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("catalog/1D/NSE/RELIANCE/2026.parquet");
    fs::create_dir_all(file.parent().unwrap()).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("open", DataType::Float64, false),
        Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false),
        Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    // Row 2 has high < open: not a valid bar.
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![
                1_000 * DAY_NANOS,
                1_001 * DAY_NANOS,
                1_002 * DAY_NANOS,
            ])),
            Arc::new(Float64Array::from(vec![100.1, 100.0, 1500.1])),
            Arc::new(Float64Array::from(vec![100.1, 99.0, 1500.1])),
            Arc::new(Float64Array::from(vec![100.1, 98.0, 1500.1])),
            Arc::new(Float64Array::from(vec![100.1, 99.0, 1500.1])),
            Arc::new(Float64Array::from(vec![10.0, 10.0, 10.0])),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(fs::File::create(&file).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let (bars, _listing) = load_catalog(root.path()).unwrap();
    let request = StoreBarRequest::new(
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        BarSpecification::new(1, BarAggregation::Day, PriceType::Last),
        None,
        None,
    )
    .unwrap();
    let read = bars.read_bars(&request).await.unwrap();

    assert_eq!(read.len(), 2);
    assert_eq!(read[0].close.value(), dec!(100.1));
    assert_eq!(read[1].close.value(), dec!(1500.1));
}
