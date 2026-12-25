//! Live risk-gate reference data (tantra-runtime gap 0039): price bands and exchange freeze
//! limits are loaded from the lakehouse root into the shared gate at boot and refreshed in the
//! background, so a fail-closed gate has the data it needs to admit orders.

use std::path::PathBuf;
use std::time::Duration;

use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use tantra_market_store::{
    CatalogInstrumentMaster, PriceBandProjectionError, PriceBandProjectionReader,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::AppState;

/// Longest tolerated age of a price band: covers a weekend plus a holiday, as bands are
/// published once per trading session.
pub const DEFAULT_MAX_REFERENCE_AGE_MS: u64 = 4 * 24 * 3_600_000;

/// How often the reference data is re-read from the lakehouse.
pub const REFERENCE_REFRESH_INTERVAL: Duration = Duration::from_secs(15 * 60);

/// Calendar days searched backwards when the requested date has no bands (holiday, or the
/// morning before ingest).
const MAX_FALLBACK_DAYS: u32 = 5;

/// Seconds east of UTC for IST (+05:30).
const IST_OFFSET_SECS: i32 = 19_800;

/// What one load applied to the gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferenceLoadReport {
    /// The date requested.
    pub trade_date: NaiveDate,
    /// Price bands applied.
    pub bands_loaded: usize,
    /// Rows the band reader skipped as invalid.
    pub bands_skipped: usize,
    /// Freeze limits applied (inserted or tightened).
    pub freeze_limits_loaded: usize,
}

/// Failure loading reference data.
#[derive(Debug, thiserror::Error)]
pub enum ReferenceLoadError {
    /// The price-band projection could not be read.
    #[error("price band projection: {0}")]
    Bands(#[from] PriceBandProjectionError),
    /// The freeze-limit read failed.
    #[error("freeze limits: {0}")]
    Freeze(String),
    /// A blocking read task failed to complete.
    #[error("reference read task: {0}")]
    Join(String),
}

/// The IST calendar date at `now`.
pub fn trade_date_ist(now: DateTime<Utc>) -> NaiveDate {
    match FixedOffset::east_opt(IST_OFFSET_SECS) {
        Some(ist) => now.with_timezone(&ist).date_naive(),
        None => now.date_naive(),
    }
}

impl AppState {
    /// Loads price bands and freeze limits from the lakehouse root into the shared gate.
    /// `Ok(None)` when no lakehouse root is configured.
    pub async fn load_risk_reference(
        &self,
        trade_date: NaiveDate,
    ) -> Result<Option<ReferenceLoadReport>, ReferenceLoadError> {
        let Some(root) = self.lakehouse_root().map(PathBuf::from) else {
            return Ok(None);
        };

        let band_root = root.clone();
        let read = tokio::task::spawn_blocking(move || {
            let reader = PriceBandProjectionReader::new(&band_root);
            let mut date = trade_date;
            let mut read = reader.read_bands(date)?;
            let mut back = 0;
            while read.bands.is_empty() && back < MAX_FALLBACK_DAYS {
                let Some(prev) = date.pred_opt() else { break };
                date = prev;
                back += 1;
                read = reader.read_bands(date)?;
            }
            Ok::<_, PriceBandProjectionError>(read)
        })
        .await
        .map_err(|e| ReferenceLoadError::Join(e.to_string()))??;

        let master_root = root.clone();
        let master =
            tokio::task::spawn_blocking(move || CatalogInstrumentMaster::open(&master_root))
                .await
                .map_err(|e| ReferenceLoadError::Join(e.to_string()))?;
        let freeze = match master {
            Ok(master) => master
                .freeze_limits(trade_date)
                .await
                .map_err(|e| ReferenceLoadError::Freeze(e.to_string()))?,
            Err(err) => {
                tracing::info!(error = %err, "no readable instruments catalog: no freeze limits loaded");
                Vec::new()
            }
        };

        let bands_skipped = read.skipped;
        let bands_loaded = read.bands.len();
        let freeze_limits_loaded = self.risk_engine.with(|e| {
            for (id, band) in read.bands {
                e.set_price_band(id, band);
            }
            let mut applied = 0;
            for (id, qty) in freeze {
                let existing = e.limits().freeze_limits.get(&id).copied();
                match existing {
                    Some(existing) if existing <= qty => {}
                    _ => {
                        e.set_freeze_limit(id, qty);
                        applied += 1;
                    }
                }
            }
            applied
        });

        Ok(Some(ReferenceLoadReport {
            trade_date,
            bands_loaded,
            bands_skipped,
            freeze_limits_loaded,
        }))
    }
}

/// Handle to the background reference refresher.
pub struct ReferenceRefresher {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl ReferenceRefresher {
    /// Signals the task and waits for it.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        if let Err(err) = self.task.await {
            tracing::warn!(error = %err, "risk reference refresher task failed");
        }
    }
}

/// Spawns the loop that loads reference data immediately and then every `interval`.
pub fn spawn_reference_refresher(state: AppState, interval: Duration) -> ReferenceRefresher {
    let (stop, mut stopped) = watch::channel(false);
    let task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = stopped.changed() => break,
            }
            let date = trade_date_ist(state.clock.now());
            match state.load_risk_reference(date).await {
                Ok(Some(report)) => tracing::debug!(?report, "refreshed risk reference data"),
                Ok(None) => {}
                Err(err) => tracing::warn!(error = %err, "refreshing risk reference data failed"),
            }
        }
    });
    ReferenceRefresher { stop, task }
}
