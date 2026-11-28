//! `/portfolio` routes: the caller's own valued portfolio and its parts.
//!
//! The user is the validated token's `token_id` when auth is on, else
//! [`DEFAULT_USER_ID`](crate::profile_store::DEFAULT_USER_ID); there is no user id in any path, so
//! a token can only ever read its own portfolio (ADR 0032 §1).
//!
//! `GET /portfolio`, `/accounts`, `/positions` and `/holdings` load the caller's stored
//! [`PortfolioDocument`], mark each distinct instrument from the live quote store (mid of
//! bid/ask, else whichever side is positive) and value it with
//! [`value_document`](crate::portfolio_valuation::value_document). An instrument with no live
//! mark is valued at its average price and reported in `unmarked_instruments`; a read error
//! counts as no mark. Totals cover accounts in the base currency only (no FX yet). The
//! persistence of the document in SQLx remains open in `docs/gaps/0040`. `GET /portfolio/trades`
//! reads the stored trade history directly.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use tantra_core::InstrumentId;
use tantra_runtime_api::{
    ErrorCode, ErrorDetail, PortfolioAccountsResponse, PortfolioDeletedResponse,
    PortfolioHoldingsResponse, PortfolioMetaDto, PortfolioPositionsResponse,
    PortfolioSummaryResponse, PortfoliosListResponse,
};
use tracing::{debug, error};

use crate::caller::Caller;
use crate::market::{error, failure, success};
use crate::portfolio_valuation::value_document;
use tantra_runtime_persistence::portfolios::DEFAULT_PORTFOLIO_ID;

use crate::{ApiJson, AppState, PortfolioDocument, PortfolioError};

/// The 503 for a `tantra serve` with no portfolios directory configured.
fn no_store() -> Response {
    error(
        ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            "no portfolios directory is configured",
        )
        .with_context(json!({"reason": "no_portfolios_dir"})),
    )
}

/// Maps a store failure onto the standard envelope, mirroring `profile_failure`.
fn store_failure(error: PortfolioError) -> Response {
    match error {
        // The id comes from a token record, never from the request: refuse, don't build a path.
        PortfolioError::InvalidUserId => failure(
            StatusCode::FORBIDDEN,
            ErrorDetail::new(
                ErrorCode::Unauthorized,
                "this token id cannot own a portfolio",
            )
            .with_context(json!({"reason": "invalid_user_id"})),
        ),
        PortfolioError::InvalidPortfolioId => failure(
            StatusCode::BAD_REQUEST,
            ErrorDetail::new(ErrorCode::ValidationInvalidRequest, "invalid portfolio id")
                .with_context(json!({"reason": "invalid_portfolio_id"})),
        ),
        PortfolioError::NotFound => failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(ErrorCode::NotFound, "portfolio not found")
                .with_context(json!({"reason": "portfolio_not_found"})),
        ),
        PortfolioError::RevisionConflict { expected, current } => failure(
            StatusCode::CONFLICT,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("revision conflict: expected {expected}, current {current}"),
            )
            .with_context(json!({
                "reason": "revision_conflict",
                "expected": expected,
                "current": current,
            })),
        ),
        PortfolioError::TooLarge { what } => failure(
            StatusCode::PAYLOAD_TOO_LARGE,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("portfolio too large: {what}"),
            )
            .with_context(json!({"reason": "portfolio_too_large"})),
        ),
        PortfolioError::Io(_)
        | PortfolioError::Json(_)
        | PortfolioError::Database(_)
        | PortfolioError::Corrupt(_) => {
            error!(error = %error, "portfolio store failure");
            failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorDetail::new(ErrorCode::InternalError, "portfolio store failure"),
            )
        }
    }
}

/// Loads the caller's portfolio document, or a response describing the failure.
async fn document_for(
    state: &AppState,
    user: &str,
    portfolio_id: &str,
) -> Result<PortfolioDocument, Response> {
    let Some(store) = state.portfolios.clone() else {
        return Err(no_store());
    };
    store.get(user, portfolio_id).await.map_err(store_failure)
}

/// Like [`document_for`], but a named portfolio that is not stored (revision 0) is a 404; the
/// default portfolio always answers.
async fn stored_document_for(
    state: &AppState,
    user: &str,
    portfolio_id: &str,
) -> Result<PortfolioDocument, Response> {
    let doc = document_for(state, user, portfolio_id).await?;
    if portfolio_id != DEFAULT_PORTFOLIO_ID && doc.revision == 0 {
        return Err(store_failure(PortfolioError::NotFound));
    }
    Ok(doc)
}

/// Live marks for the distinct instruments in `doc`; instruments without a quote are absent.
async fn marks_for(state: &AppState, doc: &PortfolioDocument) -> BTreeMap<InstrumentId, Decimal> {
    let instruments: BTreeSet<&InstrumentId> = doc
        .accounts
        .iter()
        .flat_map(|a| a.positions.iter().map(|h| &h.position.instrument))
        .collect();
    let mut marks = BTreeMap::new();
    for id in instruments {
        match state.quotes.read_quote(id, None).await {
            Ok(Some(quote)) => {
                if let Some(mark) = mark_of(quote.bid_price(), quote.ask_price()) {
                    marks.insert(id.clone(), mark);
                }
            }
            Ok(None) => {}
            Err(err) => debug!(instrument = %id, error = %err, "no mark: quote read failed"),
        }
    }
    marks
}

/// Mid when both sides are finite and positive, else the positive side, else none.
fn mark_of(bid: f64, ask: f64) -> Option<Decimal> {
    let usable = |x: f64| x.is_finite() && x > 0.0;
    // The single f64 -> Decimal boundary conversion (quote feed is f64-valued). Parse the
    // shortest round-trip decimal text rather than `from_f64_retain`, which keeps the binary
    // expansion (109.1 -> 109.0999999999999943...) and leaks float noise into market values.
    let to_dec = |x: f64| x.to_string().parse::<Decimal>().ok();
    match (usable(bid), usable(ask)) {
        (true, true) => Some((to_dec(bid)? + to_dec(ask)?) / Decimal::TWO),
        (true, false) => to_dec(bid),
        (false, true) => to_dec(ask),
        (false, false) => None,
    }
}

/// Loads and values the caller's portfolio, or a response describing the failure.
async fn summary_for(
    state: &AppState,
    user: &str,
    portfolio_id: &str,
) -> Result<PortfolioSummaryResponse, Response> {
    let doc = stored_document_for(state, user, portfolio_id).await?;
    let marks = marks_for(state, &doc).await;
    Ok(value_document(&doc, &marks))
}

/// `GET /portfolio`: the caller's valued snapshot, with totals.
pub(crate) async fn get_portfolio(State(state): State<Arc<AppState>>, caller: Caller) -> Response {
    match summary_for(&state, &caller.0, DEFAULT_PORTFOLIO_ID).await {
        Ok(summary) => success(summary),
        Err(response) => response,
    }
}

/// `GET /portfolio/accounts`: the valued accounts of the caller's portfolio.
pub(crate) async fn get_accounts(State(state): State<Arc<AppState>>, caller: Caller) -> Response {
    match summary_for(&state, &caller.0, DEFAULT_PORTFOLIO_ID).await {
        Ok(s) => success(PortfolioAccountsResponse {
            accounts: s.accounts,
        }),
        Err(response) => response,
    }
}

/// `GET /portfolio/positions`: the valued open positions, flattened across accounts.
pub(crate) async fn get_positions(State(state): State<Arc<AppState>>, caller: Caller) -> Response {
    match summary_for(&state, &caller.0, DEFAULT_PORTFOLIO_ID).await {
        Ok(s) => success(PortfolioPositionsResponse {
            positions: s.positions,
        }),
        Err(response) => response,
    }
}

/// `GET /portfolio/holdings`: the valued delivery holdings, flattened across accounts.
pub(crate) async fn get_holdings(State(state): State<Arc<AppState>>, caller: Caller) -> Response {
    match summary_for(&state, &caller.0, DEFAULT_PORTFOLIO_ID).await {
        Ok(s) => success(PortfolioHoldingsResponse {
            holdings: s.holdings,
        }),
        Err(response) => response,
    }
}

/// `GET /portfolio/trades`: the caller's trade history, in stored order.
pub(crate) async fn get_trades(State(state): State<Arc<AppState>>, caller: Caller) -> Response {
    match document_for(&state, &caller.0, DEFAULT_PORTFOLIO_ID).await {
        Ok(document) => success(tantra_runtime_api::TradesResponse {
            trades: document.trades.into_iter().map(Into::into).collect(),
        }),
        Err(response) => response,
    }
}

/// `GET /portfolios`: the caller's stored portfolios.
pub(crate) async fn list_portfolios(
    State(state): State<Arc<AppState>>,
    caller: Caller,
) -> Response {
    let Some(store) = state.portfolios.clone() else {
        return no_store();
    };
    match store.list(&caller.0).await {
        Ok(metas) => success(PortfoliosListResponse {
            portfolios: metas
                .into_iter()
                .map(|m| PortfolioMetaDto {
                    portfolio_id: m.portfolio_id,
                    revision: m.revision,
                    base_currency: m.base_currency,
                })
                .collect(),
        }),
        Err(err) => store_failure(err),
    }
}

/// `GET /portfolios/{id}`: one valued portfolio; 404 when a named portfolio is not stored.
pub(crate) async fn get_portfolio_by_id(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
) -> Response {
    match summary_for(&state, &caller.0, &id).await {
        Ok(summary) => success(summary),
        Err(response) => response,
    }
}

/// `GET /portfolios/{id}/document`: the raw stored document, the thing a client edits.
pub(crate) async fn get_portfolio_document(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
) -> Response {
    match stored_document_for(&state, &caller.0, &id).await {
        Ok(doc) => success(doc),
        Err(response) => response,
    }
}

/// `PUT /portfolios/{id}`: replace (or create) a portfolio; the body's `revision` is the one the
/// client last read (0 to create).
pub(crate) async fn put_portfolio(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
    ApiJson(document): ApiJson<PortfolioDocument>,
) -> Response {
    let Some(store) = state.portfolios.clone() else {
        return no_store();
    };
    let expected = document.revision;
    match store
        .put(&caller.0, &id, expected, document, chrono::Utc::now())
        .await
    {
        Ok(stored) => success(stored),
        Err(err) => store_failure(err),
    }
}

/// Query of `DELETE /portfolios/{id}`.
#[derive(Debug, Deserialize)]
pub(crate) struct DeleteQuery {
    /// The revision the client last read.
    revision: u64,
}

/// `DELETE /portfolios/{id}?revision=N`: delete a portfolio if `N` is its stored revision.
pub(crate) async fn delete_portfolio(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
    Query(query): Query<DeleteQuery>,
) -> Response {
    let Some(store) = state.portfolios.clone() else {
        return no_store();
    };
    match store.delete(&caller.0, &id, query.revision).await {
        Ok(()) => success(PortfolioDeletedResponse { portfolio_id: id }),
        Err(err) => store_failure(err),
    }
}
