//! Handler for `GET /screener/scans`.
//!
//! The query is resolved by `tantra-api` (bounded universe, validated filter); this handler only
//! reads each instrument's bars through the ports and hands them to the pure evaluator, one
//! instrument at a time so memory stays bounded by the largest single history.

use std::cmp::Ordering;
use std::sync::Arc;

use axum::{extract::State, response::Response};
use tantra_core::InstrumentId;
use tantra_runtime_api::wire::{
    BarAggregation, BarSpecification, ErrorCode, ErrorDetail, PriceType,
};
use tantra_runtime_api::{
    MAX_SCREENER_UNIVERSE, ResolvedScreenerUniverse, ScreenerQuery, ScreenerResponse,
    ScreenerResultRow, ScreenerSortDir, check_scan_budget,
};
use tantra_runtime_engine::runtime::market_feed::ports::StoreBarRequest;
use tantra_runtime_engine::runtime::market_feed::wire::UnixNanos;

use crate::AppState;
use crate::market::{
    ApiQuery, MAX_BAR_ROWS, check_row_cap, instrument_not_found, port_failure, success,
    unprocessable,
};

/// Converts the REST contract's bar specification (`tantra_runtime_api::wire`) to `tantra-me-feed`'s own
/// `BarSpecification`, at the boundary where this handler reads bars through the feed port.
/// Mirrors `catalog::to_feed_spec` (private to that module, so duplicated here rather than
/// reaching into a module this file doesn't own).
fn to_feed_spec(
    spec: BarSpecification,
) -> tantra_runtime_engine::runtime::market_feed::wire::BarSpecification {
    let aggregation = match spec.aggregation() {
        BarAggregation::Second => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Second
        }
        BarAggregation::Minute => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Minute
        }
        BarAggregation::Hour => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Hour
        }
        BarAggregation::Day => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Day
        }
        BarAggregation::Week => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Week
        }
        BarAggregation::Month => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Month
        }
    };
    let price_type = match spec.price_type() {
        PriceType::Last => tantra_runtime_engine::runtime::market_feed::wire::PriceType::Last,
        PriceType::Bid => tantra_runtime_engine::runtime::market_feed::wire::PriceType::Bid,
        PriceType::Ask => tantra_runtime_engine::runtime::market_feed::wire::PriceType::Ask,
        PriceType::Open | PriceType::High | PriceType::Low => {
            tantra_runtime_engine::runtime::market_feed::wire::PriceType::Last
        }
    };
    let step = u32::try_from(spec.step()).unwrap_or(u32::MAX);
    tantra_runtime_engine::runtime::market_feed::wire::BarSpecification::new(
        step,
        aggregation,
        price_type,
    )
}

/// `GET /screener/scans`: the universe instruments passing the filter, in instrument-id order.
///
/// An unknown instrument is a 404 and a metric a bar dataset cannot compute is a 422
/// (`reason: unsupported_metric`): a partial or empty answer is never passed off as a result.
/// Matches are paged by `limit` (default and maximum `MAX_SCREENER_ROWS`) and `cursor`; a
/// further page sets `truncated` and `next_cursor`. Over the bar budget the answer is a 422
/// `too_many_rows` (narrow the universe or page with a smaller `limit`).
pub(crate) async fn get_screener_scan(
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<ScreenerQuery>,
) -> Response {
    let resolved = match query.resolve() {
        Ok(resolved) => resolved,
        Err(detail) => return unprocessable(detail),
    };
    if tantra_runtime_engine::runtime::market_feed::core_interval(to_feed_spec(resolved.spec))
        .is_none()
    {
        return unprocessable(tantra_runtime_api::ErrorDetail::new(
            tantra_runtime_api::ErrorCode::ValidationInvalidRequest,
            "screener timeframe has no core timeframe equivalent",
        ));
    }
    let universe_ids: Vec<InstrumentId> = match &resolved.universe {
        ResolvedScreenerUniverse::Explicit(ids) => ids.clone(),
        ResolvedScreenerUniverse::Named(name) => {
            let as_of = resolved
                .to
                .map(|dt| (dt - chrono::Duration::nanoseconds(1)).date_naive());
            let members = state.universes.members(name, as_of);
            if members.is_empty() {
                return unprocessable(
                    ErrorDetail::new(
                        ErrorCode::ValidationInvalidRequest,
                        format!("unknown or empty universe {name:?}"),
                    )
                    .with_context(serde_json::json!({
                        "field": "universe",
                        "reason": "unknown_universe",
                    })),
                );
            }
            let mut ids: Vec<InstrumentId> =
                members.into_iter().map(|m| m.instrument.clone()).collect();
            ids.sort_by_key(|id| id.to_string());
            ids.dedup();
            ids.truncate(MAX_SCREENER_UNIVERSE);
            ids
        }
    };
    let mut rows: Vec<ScreenerResultRow> = Vec::new();
    let mut bars_read = 0usize;
    let mut next_cursor: Option<String> = None;
    let is_ranked = resolved.sort_by.is_some();
    for id in &universe_ids {
        // When unsorted, the universe is sorted by canonical text, so a cursor is a lower bound.
        if !is_ranked
            && let Some(cursor) = &resolved.cursor
            && id.to_string().as_str() <= cursor.as_str()
        {
            continue;
        }
        match state.instruments.get_instrument(id).await {
            Ok(Some(_)) => {}
            Ok(None) => return instrument_not_found(id),
            Err(error) => return port_failure(error),
        }
        let request = match StoreBarRequest::new(
            id.clone(),
            to_feed_spec(resolved.spec),
            None,
            resolved.to.map(UnixNanos::from_datetime),
        ) {
            Ok(request) => request,
            Err(error) => return port_failure(error),
        };
        let bars = match state.bars.read_bars(&request).await {
            Ok(bars) => bars,
            Err(error) => return port_failure(error),
        };
        if let Err(detail) = check_row_cap(bars.len(), MAX_BAR_ROWS) {
            return unprocessable(detail);
        }
        bars_read = bars_read.saturating_add(bars.len());
        if let Err(detail) = check_scan_budget(bars_read) {
            return unprocessable(detail);
        }
        match resolved.evaluate(id, &bars) {
            Ok(Some(row)) => {
                if !is_ranked && rows.len() == resolved.limit {
                    // One match past the page proves there is a next page.
                    next_cursor = rows.last().map(|r| {
                        format!(
                            "{}.{}",
                            r.instrument_id.symbol(),
                            r.instrument_id.exchange()
                        )
                    });
                    break;
                }
                rows.push(row);
            }
            Ok(None) => {}
            Err(detail) => return unprocessable(detail),
        }
    }
    if let Some(sort_key) = &resolved.sort_by {
        rows.sort_by(|a, b| {
            let va = a.metrics.get(sort_key).and_then(|v| *v);
            let vb = b.metrics.get(sort_key).and_then(|v| *v);
            let metric_ord = match (va, vb) {
                (Some(x), Some(y)) => match resolved.sort_dir {
                    ScreenerSortDir::Asc => x.cmp(&y),
                    ScreenerSortDir::Desc => y.cmp(&x),
                },
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            };
            metric_ord.then_with(|| {
                a.instrument_id
                    .to_string()
                    .cmp(&b.instrument_id.to_string())
            })
        });
        let start = resolved
            .cursor
            .as_deref()
            .and_then(|c| rows.iter().position(|r| r.instrument_id.to_string() == c))
            .map_or(0, |i| i + 1);
        let remaining = &rows[start..];
        let truncated = remaining.len() > resolved.limit;
        let page: Vec<ScreenerResultRow> = remaining.iter().take(resolved.limit).cloned().collect();
        let next_cursor = if truncated {
            page.last().map(|r| {
                format!(
                    "{}.{}",
                    r.instrument_id.symbol(),
                    r.instrument_id.exchange()
                )
            })
        } else {
            None
        };
        return success(ScreenerResponse {
            rows: page,
            truncated,
            next_cursor,
        });
    }
    success(ScreenerResponse {
        rows,
        truncated: next_cursor.is_some(),
        next_cursor,
    })
}
