//! Chat market adapters stamp `as_of` from the injected clock (gap 0025).

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use tantra_agent_chat_tools::ports::snapshot::{SnapshotNeeds, SnapshotSource};
use tantra_runtime_engine::chat::chat_market::FeedSnapshotSource;
use tantra_runtime_engine::runtime::clock::FixedWallClock;
use tantra_runtime_engine::runtime::market_feed::ports::InstrumentMaster;
use tantra_runtime_engine::runtime::market_feed::{Dataset, DatasetReader};

#[tokio::test]
async fn snapshot_as_of_is_the_injected_instant() {
    let fixed = Utc.with_ymd_and_hms(2031, 1, 2, 10, 0, 0).unwrap();
    let reader = Arc::new(DatasetReader::from_dataset(
        Dataset::from_slices(vec![]).unwrap(),
    ));
    let source = FeedSnapshotSource::new(reader as Arc<dyn InstrumentMaster>)
        .with_clock(Arc::new(FixedWallClock(fixed)));
    let data = source
        .snapshot(&SnapshotNeeds::for_tool("screen"))
        .await
        .unwrap();
    assert_eq!(data.as_of, fixed);
}
