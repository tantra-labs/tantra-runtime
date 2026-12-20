//! Handlers for `GET /api/v2/universes` and `GET /api/v2/universes/{id}`.
//!
//! Backed purely by Lakehouse v3 `reference/index_membership` projections
//! (`IndexMembershipProjectionReader`). Zero fabricated fallback lists: when no
//! index membership projections exist, `GET /universes` returns an empty list
//! and `GET /universes/{id}` returns `404 not_found`.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use tantra_market_store::canonical_index_id;
use tantra_runtime_api::{
    ErrorCode, ErrorDetail, UniverseDetailQuery, UniverseDetailResponse, UniverseMemberDto,
    UniverseSummaryDto, UniversesQuery, UniversesResponse,
};

use crate::AppState;
use crate::market::{ApiQuery, failure, success, unprocessable};

/// `GET /api/v2/universes` — list active or point-in-time index/constituent universes.
pub(crate) async fn get_universes(
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<UniversesQuery>,
) -> Response {
    let resolved = match query.resolve() {
        Ok(r) => r,
        Err(detail) => return unprocessable(detail),
    };

    let mut summaries = state.universes.universes(resolved.as_of);
    if let Some(exchange) = resolved.exchange {
        summaries.retain(|s| s.exchange == exchange);
    }
    if let Some(q) = resolved.q {
        let needle_lower = q.to_ascii_lowercase();
        let needle_canon = canonical_index_id(q);
        summaries.retain(|s| {
            s.index_id.contains(&needle_lower)
                || (!needle_canon.is_empty() && s.index_id.contains(&needle_canon))
                || s.display_name
                    .as_deref()
                    .is_some_and(|name| name.to_ascii_lowercase().contains(&needle_lower))
        });
    }

    let universes = summaries
        .into_iter()
        .map(|s| UniverseSummaryDto {
            index_id: s.index_id,
            display_name: s.display_name,
            exchange: s.exchange,
            member_count: s.member_count,
            earliest_from_date: s.earliest_from_date,
            latest_from_date: s.latest_from_date,
            has_weights: s.has_weights,
            source: s.source,
        })
        .collect();

    success(UniversesResponse {
        universes,
        as_of: resolved.as_of,
        data_commit: state.data_commit().map(|c| c.commit_sha.clone()),
    })
}

/// `GET /api/v2/universes/{id}` — return active or point-in-time constituents for an index universe.
pub(crate) async fn get_universe_by_id(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    ApiQuery(query): ApiQuery<UniverseDetailQuery>,
) -> Response {
    let as_of = match query.resolve_as_of() {
        Ok(d) => d,
        Err(detail) => return unprocessable(detail),
    };

    let rows = state.universes.members(&id, as_of);
    let Some(first) = rows.first() else {
        return failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(ErrorCode::NotFound, format!("universe {id:?} not found")),
        );
    };

    let index_id = first.index_id.clone();
    let display_name = rows.iter().find_map(|r| r.display_name.clone());
    let exchange = first.instrument.exchange();
    let member_count = rows.len();
    let members = rows
        .into_iter()
        .map(|r| UniverseMemberDto {
            instrument_id: r.instrument.clone(),
            symbol: r.instrument.symbol().to_string(),
            series: r.series.clone(),
            isin: r.isin.clone(),
            sector: r.sector.as_ref().map(ToString::to_string),
            from_date: r.from_date,
            to_date: r.to_date,
            weight: r.weight,
            source: r.source.clone(),
        })
        .collect();

    success(UniverseDetailResponse {
        index_id,
        display_name,
        exchange,
        as_of,
        member_count,
        data_commit: state.data_commit().map(|c| c.commit_sha.clone()),
        members,
    })
}
