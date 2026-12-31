//! A bar reader over the `tantra-data` Parquet catalog.
//!
//! `tantra-data` writes bars as `{root}/catalog/{TF}/{EXCHANGE}/{SYMBOL}/{PART}.parquet`, e.g.
//! `catalog/1D/NSE/HDFCBANK/2024.parquet` or `catalog/5M/NSE/RELIANCE/2026.parquet`: one
//! directory per timeframe, the partition files of a symbol sorted by name (years) and holding
//! the usual `ts, open, high, low, close, volume` bar columns. The timeframe is the directory
//! name (`1D`, `5M`, `1H`, `1W`, `1MO`, case-insensitive), so a symbol can be served at several
//! timeframes, which a single [`DatasetReader`] cannot (it holds one slice per instrument).
//!
//! [`CatalogBars`] therefore holds one [`Dataset`] per timeframe and answers [`BarReader`] from
//! the one whose spec the request names. Instruments, quotes and depth come from a
//! [`DatasetReader`] over each instrument's most recent slice (see [`load_catalog`]).

use std::path::{Path, PathBuf};

use crate::backtest::catalog::{CatalogError, CatalogLoader};
use crate::runtime::market_feed::ports::{BarReader, StoreBarRequest};
use crate::runtime::market_feed::wire::UnixNanos;
use crate::runtime::market_feed::{
    ColumnarSlice, ColumnarSliceBuilder, Dataset, DatasetBuildError, DatasetReader,
    ParquetBarSource, ParquetError,
};
use async_trait::async_trait;
use rust_decimal::prelude::ToPrimitive;
use tantra_core::Bar;
use tantra_core::{Exchange, InstrumentId};
use tantra_core::{PortError, PortResult};
use tantra_market_store::{ManifestCommit, ManifestError};
use tantra_runtime_api::parse_timeframe;
use tantra_runtime_api::wire::{BarAggregation, BarSpecification, PriceType};
use thiserror::Error;

/// Converts the REST contract's bar specification (`tantra_runtime_api::wire`, this crate's own
/// catalog-timeframe vocabulary — see [`load_catalog`]/[`parse_timeframe`]) to
/// `tantra-me-feed`'s own `BarSpecification`, right at the boundary where this file calls
/// into that crate's Parquet readers ([`ColumnarSliceBuilder::new`], [`ParquetBarSource`])
/// and compares against [`BarRequest::spec`]. `parse_timeframe` only ever produces
/// `PriceType::Last`, so the catalog never actually exercises the `Open`/`High`/`Low`
/// fallback below; `tantra-me-feed`'s bar engine has no price-type for them (only
/// `Last`/`Bid`/`Ask`/`Mid`).
pub fn to_feed_spec(spec: BarSpecification) -> crate::runtime::market_feed::wire::BarSpecification {
    let aggregation = match spec.aggregation() {
        BarAggregation::Second => crate::runtime::market_feed::wire::BarAggregation::Second,
        BarAggregation::Minute => crate::runtime::market_feed::wire::BarAggregation::Minute,
        BarAggregation::Hour => crate::runtime::market_feed::wire::BarAggregation::Hour,
        BarAggregation::Day => crate::runtime::market_feed::wire::BarAggregation::Day,
        BarAggregation::Week => crate::runtime::market_feed::wire::BarAggregation::Week,
        BarAggregation::Month => crate::runtime::market_feed::wire::BarAggregation::Month,
    };
    let price_type = match spec.price_type() {
        PriceType::Last => crate::runtime::market_feed::wire::PriceType::Last,
        PriceType::Bid => crate::runtime::market_feed::wire::PriceType::Bid,
        PriceType::Ask => crate::runtime::market_feed::wire::PriceType::Ask,
        PriceType::Open | PriceType::High | PriceType::Low => {
            crate::runtime::market_feed::wire::PriceType::Last
        }
    };
    let step = u32::try_from(spec.step()).unwrap_or(u32::MAX);
    crate::runtime::market_feed::wire::BarSpecification::new(step, aggregation, price_type)
}

/// The directory under a data root that holds the bar catalog.
pub const CATALOG_DIR: &str = "catalog";

/// Why the catalog could not be loaded.
#[derive(Debug, Error)]
pub enum CatalogLoadError {
    /// A directory or entry could not be read.
    #[error("cannot read catalog {path}: {source}")]
    Io {
        /// The path being read.
        path: PathBuf,
        /// The underlying error.
        source: std::io::Error,
    },
    /// A timeframe directory name is not a timeframe such as `1D` or `5M`.
    #[error("catalog directory {0:?} is not a timeframe such as 1D or 5M")]
    Timeframe(String),
    /// A partition file could not be read.
    #[error("reading {path}: {source}")]
    Parquet {
        /// The partition file.
        path: PathBuf,
        /// The underlying error.
        source: ParquetError,
    },
    /// The rows broke a dataset invariant.
    #[error(transparent)]
    Dataset(#[from] DatasetBuildError),
    /// Lakehouse v3 manifest or ref resolution failed.
    #[error("manifest error: {0}")]
    Manifest(#[from] ManifestError),
    /// Lakehouse v3 catalog read failed.
    #[error("lakehouse catalog error: {0}")]
    BacktestCatalog(#[from] CatalogError),
}

/// Stored bars of the catalog, one [`Dataset`] per timeframe.
#[derive(Clone, Debug)]
pub struct CatalogBars {
    timeframes: Vec<(BarSpecification, DatasetReader, Dataset)>,
}

impl CatalogBars {
    /// The timeframes held, in catalog directory order.
    pub fn timeframes(&self) -> impl Iterator<Item = &BarSpecification> + '_ {
        self.timeframes.iter().map(|(spec, _, _)| spec)
    }
}

#[async_trait]
impl BarReader for CatalogBars {
    async fn read_bars(&self, request: &StoreBarRequest) -> PortResult<Vec<Bar>> {
        let found = self.timeframes.iter().find(|(spec, _, dataset)| {
            to_feed_spec(*spec) == request.spec() && dataset.slice(request.instrument()).is_some()
        });
        match found {
            Some((_, reader, _)) => reader.read_bars(request).await,
            None => Err(PortError::Unsupported(format!(
                "{} has no bars at the requested timeframe",
                request.instrument()
            ))),
        }
    }
}

/// Loads `{root}/catalog`: the per-timeframe bars and a reader listing every instrument found.
///
/// The listing reader holds, per instrument, the slice whose last bar is the most recent across
/// timeframes, so derived quotes are as fresh as the catalog allows. Blocks on I/O; call once at
/// start-up. Rows whose timestamp is not after the previous partition's last bar are dropped,
/// so overlapping partitions do not fail the load.
pub fn load_catalog(root: &Path) -> Result<(CatalogBars, DatasetReader), CatalogLoadError> {
    let catalog = root.join(CATALOG_DIR);
    let mut timeframes = Vec::new();
    let mut latest: std::collections::BTreeMap<InstrumentId, ColumnarSlice> = Default::default();
    for tf_dir in sorted_dirs(&catalog)? {
        let name = file_name(&tf_dir);
        let spec = parse_timeframe(&name.to_ascii_lowercase())
            .map_err(|_| CatalogLoadError::Timeframe(name.clone()))?;
        let mut slices = Vec::new();
        for exchange_dir in sorted_dirs(&tf_dir)? {
            let exchange_name = file_name(&exchange_dir);
            let exchange = exchange_name
                .parse::<Exchange>()
                .map_err(|_| CatalogLoadError::Timeframe(exchange_name.clone()))?;
            for symbol_dir in sorted_dirs(&exchange_dir)? {
                let id = InstrumentId::try_new(exchange, file_name(&symbol_dir)).map_err(|e| {
                    CatalogLoadError::Io {
                        path: symbol_dir.clone(),
                        source: std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()),
                    }
                })?;
                let slice = read_symbol(&symbol_dir, id, spec)?;
                if !slice.is_empty() {
                    slices.push(slice);
                }
            }
        }
        for slice in &slices {
            let newer = latest
                .get(slice.instrument())
                .is_none_or(|held| slice.timestamps().last() > held.timestamps().last());
            if newer {
                latest.insert(slice.instrument().clone(), slice.clone());
            }
        }
        let dataset = Dataset::from_slices(slices)?;
        timeframes.push((spec, DatasetReader::from_dataset(dataset.clone()), dataset));
    }
    let listing =
        DatasetReader::from_dataset(Dataset::from_slices(latest.into_values().collect())?);
    Ok((CatalogBars { timeframes }, listing))
}

/// Loads Lakehouse v3 market bars (`market/bars`) at `reference` (or `refs/heads/main` when
/// `None`) using `reference/aliases` canonical symbology, returning the per-timeframe bar store,
/// a latest-slice listing reader, and the resolved [`ManifestCommit`] metadata.
pub fn load_lakehouse_v3(
    root: &Path,
    reference: Option<&str>,
) -> Result<(CatalogBars, DatasetReader, Option<ManifestCommit>), CatalogLoadError> {
    let mut loader = CatalogLoader::new(root).with_legacy_fallback(false);
    if let Some(r) = reference {
        loader = loader.with_ref(r);
    }
    let (commit, grouped) = loader.load_v3_bars_grouped()?;
    let mut timeframes = Vec::with_capacity(grouped.len());
    let mut latest: std::collections::BTreeMap<InstrumentId, ColumnarSlice> = Default::default();

    for (tf_name, inst_map) in grouped {
        let spec = parse_timeframe(&tf_name.to_ascii_lowercase())
            .map_err(|_| CatalogLoadError::Timeframe(tf_name.clone()))?;
        let feed_spec = to_feed_spec(spec);
        let mut slices = Vec::with_capacity(inst_map.len());
        for (id, bars) in inst_map {
            if bars.is_empty() {
                continue;
            }
            let mut builder = ColumnarSliceBuilder::new(id, feed_spec);
            let mut ts_buf = Vec::with_capacity(bars.len());
            let mut open_buf = Vec::with_capacity(bars.len());
            let mut high_buf = Vec::with_capacity(bars.len());
            let mut low_buf = Vec::with_capacity(bars.len());
            let mut close_buf = Vec::with_capacity(bars.len());
            let mut vol_buf = Vec::with_capacity(bars.len());

            for bar in bars {
                ts_buf.push(UnixNanos::from_datetime(bar.timestamp));
                open_buf.push(bar.open.value().to_f64().unwrap_or_default());
                high_buf.push(bar.high.value().to_f64().unwrap_or_default());
                low_buf.push(bar.low.value().to_f64().unwrap_or_default());
                close_buf.push(bar.close.value().to_f64().unwrap_or_default());
                vol_buf.push(bar.volume.value().to_f64().unwrap_or_default());
            }
            builder.push_rows(
                &ts_buf, &open_buf, &high_buf, &low_buf, &close_buf, &vol_buf,
            )?;
            let slice = builder.finish()?;
            if !slice.is_empty() {
                let newer = latest
                    .get(slice.instrument())
                    .is_none_or(|held| slice.timestamps().last() > held.timestamps().last());
                if newer {
                    latest.insert(slice.instrument().clone(), slice.clone());
                }
                slices.push(slice);
            }
        }
        let dataset = Dataset::from_slices(slices)?;
        timeframes.push((spec, DatasetReader::from_dataset(dataset.clone()), dataset));
    }

    let listing =
        DatasetReader::from_dataset(Dataset::from_slices(latest.into_values().collect())?);
    Ok((CatalogBars { timeframes }, listing, commit))
}

/// Concatenates a symbol's partition files, in file-name order, into one slice.
fn read_symbol(
    dir: &Path,
    id: InstrumentId,
    spec: BarSpecification,
) -> Result<ColumnarSlice, CatalogLoadError> {
    let mut parts = entries(dir)?
        .into_iter()
        .filter(|path| path.is_file() && path.extension().is_some_and(|ext| ext == "parquet"))
        .collect::<Vec<_>>();
    parts.sort();
    let feed_spec = to_feed_spec(spec);
    let mut builder = ColumnarSliceBuilder::new(id.clone(), feed_spec);
    let mut last = None;
    for path in parts {
        let part = ParquetBarSource::with_spec(&path, id.clone(), feed_spec)
            .columnar()
            .map_err(|source| CatalogLoadError::Parquet {
                path: path.clone(),
                source,
            })?;
        let ts = part.timestamps();
        let skip = last.map_or(0, |at| ts.partition_point(|t| *t <= at));
        let end = ts.len();
        builder.push_rows(
            &ts[skip..end],
            &part.opens()[skip..end],
            &part.highs()[skip..end],
            &part.lows()[skip..end],
            &part.closes()[skip..end],
            &part.volumes()[skip..end],
        )?;
        last = last.max(ts.last().copied());
    }
    Ok(builder.finish()?)
}

fn entries(dir: &Path) -> Result<Vec<PathBuf>, CatalogLoadError> {
    let io = |source| CatalogLoadError::Io {
        path: dir.to_path_buf(),
        source,
    };
    let mut paths = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(io)? {
        paths.push(entry.map_err(io)?.path());
    }
    Ok(paths)
}

/// Sub-directories of `dir`, sorted, skipping hidden ones (e.g. `.gitkeep` holders).
fn sorted_dirs(dir: &Path) -> Result<Vec<PathBuf>, CatalogLoadError> {
    let mut dirs = entries(dir)?
        .into_iter()
        .filter(|path| path.is_dir() && !file_name(path).starts_with('.'))
        .collect::<Vec<_>>();
    dirs.sort();
    Ok(dirs)
}

fn file_name(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}
