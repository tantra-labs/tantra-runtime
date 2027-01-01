//! `/portfolio` routes: the caller's own valued portfolio and its parts.
//!
//! The user is the validated token's `token_id` when auth is on, else
//! [`DEFAULT_USER_ID`](tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID); there is no user id in any path, so
//! a token can only ever read its own portfolio (ADR 0032 §1).
//!
//! `GET /portfolio`, `/accounts`, `/positions` and `/holdings` load the caller's stored
//! [`PortfolioDocument`], mark each distinct instrument from the live quote store (mid of
//! bid/ask, else whichever side is positive) and value it with
//! [`value_document`](tantra_runtime_engine::portfolio::portfolio_valuation::value_document). An instrument with no live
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
use tantra_core::{InstrumentId, Money, Price};
use tantra_ledger::allocation::AllocationError;
use tantra_ledger::allocation::concentration::{
    self as conc, BookValuation, ConcentrationSnapshot, InstrumentClassification, ProposedTrade,
};
use tantra_risk::{ConcentrationInput, ProposedExposure, evaluate_concentration};
use tantra_runtime_api::capital_gains::{
    CapitalGainsQuery, FinancialYearGainsDto, PortfolioCapitalGainsResponse, RealizedLotDto,
};
use tantra_runtime_api::rebalance::{
    MAX_REBALANCE_UNIVERSE, PortfolioRebalanceRequest, PortfolioRebalanceResponse, RebalanceLegDto,
    RebalanceTargetDto,
};
use tantra_runtime_api::{
    ErrorCode, ErrorDetail, ExcludedInstrumentDto, GateInstrumentWeightDto, GateReportDto,
    GateSectorWeightDto, ImpactTradeDto, InstrumentWeightDto, PortfolioAccountsResponse,
    PortfolioDeletedResponse, PortfolioHoldingsResponse, PortfolioImpactRequest,
    PortfolioImpactResponse, PortfolioMetaDto, PortfolioPositionsResponse, PortfolioRiskQuery,
    PortfolioRiskResponse, PortfolioSummaryResponse, PortfoliosListResponse, RiskRangeDto,
    TimeSeriesRiskDto, UnderlyingWeightDto,
};
use tantra_runtime_engine::portfolio::portfolio_risk_series::{
    MAX_RISK_HOLDINGS, RiskSeriesInput, compute_time_series_risk,
};
use tracing::{debug, error};

use crate::caller::Caller;
use crate::market::{error, failure, success};
use tantra_runtime_engine::portfolio::portfolio_risk::{HeldBook, held_book, signed_book};
use tantra_runtime_engine::portfolio::portfolio_valuation::value_document;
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
        PortfolioError::Invalid { what } => failure(
            StatusCode::BAD_REQUEST,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("invalid portfolio: {what}"),
            )
            .with_context(json!({"reason": "portfolio_invalid"})),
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
    let mut doc = store.get(user, portfolio_id).await.map_err(store_failure)?;
    canonicalize_positions(&mut doc);
    Ok(doc)
}

/// Rewrites every held instrument to its series-free listing id (`NSE:X-EQ` -> `NSE:X`; the
/// exchange is never changed) so positions match bars, quotes and the instrument listing.
/// Trades and order history are left as recorded. See workspace plan 0033.
fn canonicalize_positions(doc: &mut PortfolioDocument) {
    for account in &mut doc.accounts {
        for held in &mut account.positions {
            held.position.instrument = held.position.instrument.canonical_listing();
        }
    }
}

/// Like [`document_for`], but a named portfolio that is not stored (revision 0) is a 404; the
/// default portfolio always answers.
pub(crate) async fn stored_document_for(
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
pub(crate) async fn marks_for(
    state: &AppState,
    doc: &PortfolioDocument,
) -> BTreeMap<InstrumentId, Decimal> {
    let instruments: BTreeSet<InstrumentId> = doc
        .accounts
        .iter()
        .flat_map(|a| a.positions.iter().map(|h| h.position.instrument.clone()))
        .collect();
    marks_of_ids(state, instruments.into_iter().collect()).await
}

/// Live marks for the given instruments (looked up by canonical listing id, keyed by the
/// caller's id); instruments without a quote are absent.
async fn marks_of_ids(state: &AppState, ids: Vec<InstrumentId>) -> BTreeMap<InstrumentId, Decimal> {
    let mut marks = BTreeMap::new();
    for id in &ids {
        let listing = id.canonical_listing();
        let mark_opt = match state.quotes.read_quote(&listing, None).await {
            Ok(Some(quote)) => quote.mark(),
            Ok(None) => None,
            Err(err) => {
                debug!(instrument = %id, error = %err, "no mark: quote read failed");
                None
            }
        };
        if let Some(mark) = mark_opt {
            marks.insert(id.clone(), mark);
        }
    }
    marks
}

/// Loads and values the caller's portfolio, or a response describing the failure.
pub(crate) async fn summary_for(
    state: &AppState,
    user: &str,
    portfolio_id: &str,
) -> Result<PortfolioSummaryResponse, Response> {
    summary_and_doc_for(state, user, portfolio_id)
        .await
        .map(|(_, summary)| summary)
}

/// Like [`summary_for`], also returning the stored document (for its metadata).
pub(crate) async fn summary_and_doc_for(
    state: &AppState,
    user: &str,
    portfolio_id: &str,
) -> Result<(PortfolioDocument, PortfolioSummaryResponse), Response> {
    let doc = stored_document_for(state, user, portfolio_id).await?;
    let marks = marks_for(state, &doc).await;
    let summary = value_document(&doc, &marks);
    Ok((doc, summary))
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
                    name: m.name,
                    workspace_id: m.workspace_id,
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
        .put(&caller.0, &id, expected, document, state.clock.now())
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

/// Sector and underlying lookups for a set of instruments, in both crates' shapes.
pub(crate) struct Classes {
    /// For the ledger concentration math (underlying as instrument-id text).
    pub(crate) ledger: BTreeMap<InstrumentId, InstrumentClassification>,
    /// For the risk gate (underlying as instrument id).
    pub(crate) risk: BTreeMap<InstrumentId, tantra_risk::InstrumentClassification>,
    /// Instruments with no sector.
    pub(crate) unclassified: Vec<InstrumentId>,
}

/// Classifies `ids`: the sector from the boot-loaded projections as of `today`, the underlying
/// from the instrument master (an error counts as no underlying).
pub(crate) async fn classify(
    state: &AppState,
    ids: Vec<InstrumentId>,
    today: chrono::NaiveDate,
) -> Classes {
    let mut out = Classes {
        ledger: BTreeMap::new(),
        risk: BTreeMap::new(),
        unclassified: Vec::new(),
    };
    for id in &ids {
        let sector = state
            .classifications
            .lookup(id, today)
            .and_then(|c| c.sector.clone());
        let underlying = match state.instruments.get_instrument(id).await {
            // The master carries a bare underlying symbol; it trades on the same exchange.
            Ok(found) => found
                .and_then(|i| i.underlying().map(str::to_owned))
                .and_then(|sym| InstrumentId::try_new(id.exchange(), &sym).ok()),
            Err(err) => {
                debug!(instrument = %id, error = %err, "no underlying: instrument lookup failed");
                None
            }
        };
        if sector.is_none() {
            out.unclassified.push(id.clone());
        }
        out.ledger.insert(
            id.clone(),
            InstrumentClassification {
                sector: sector.clone(),
                underlying: underlying.as_ref().map(ToString::to_string),
            },
        );
        out.risk.insert(
            id.clone(),
            tantra_risk::InstrumentClassification { sector, underlying },
        );
    }
    out
}

/// The 422 for a ledger concentration failure.
fn concentration_unavailable(err: &AllocationError) -> Response {
    failure(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorDetail::new(ErrorCode::ValidationInvalidRequest, err.to_string())
            .with_context(json!({"reason": "concentration_unavailable"})),
    )
}

/// The live-marked concentration of a valued summary: the held book and its ledger snapshot.
pub(crate) async fn live_snapshot(
    state: &AppState,
    summary: &PortfolioSummaryResponse,
    today: chrono::NaiveDate,
) -> Result<(HeldBook, Classes, ConcentrationSnapshot), AllocationError> {
    let held = held_book(summary);
    let classes = classify(state, held.signed.keys().cloned().collect(), today).await;
    let snapshot =
        conc::compute_signed_concentration_snapshot(&signed_book(&held), &classes.ledger, None)?;
    Ok((held, classes, snapshot))
}

/// `GET /portfolios/{id}/risk`: concentration of the live-marked book. Weights are over gross
/// exposure, so shorts weigh by `|value|` (the ledger's signed concentration math).
pub(crate) async fn get_portfolio_risk(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
    crate::ApiQuery(query): crate::ApiQuery<PortfolioRiskQuery>,
) -> Response {
    let (doc, summary) = match summary_and_doc_for(&state, &caller.0, &id).await {
        Ok(v) => v,
        Err(response) => return response,
    };
    let range = match query.range.as_deref() {
        None => None,
        Some(raw) => match RiskRangeDto::parse(raw) {
            Some(r) => Some(r),
            None => {
                return crate::market::unprocessable(crate::experimental_analysis::invalid_field(
                    "range",
                    "invalid_range",
                    format!("range must be one of 3M, 6M, 1Y, 2Y, 3Y, 5Y, got {raw}"),
                ));
            }
        },
    };
    let today = state.clock.now().date_naive();
    let (held, classes, snapshot) = match live_snapshot(&state, &summary, today).await {
        Ok(v) => v,
        Err(err) => return concentration_unavailable(&err),
    };
    let mut weights: Vec<InstrumentWeightDto> = snapshot
        .weights
        .iter()
        .map(|(instrument, weight)| InstrumentWeightDto {
            instrument: instrument.clone(),
            weight: *weight,
        })
        .collect();
    weights.sort_by(|a, b| {
        b.weight
            .cmp(&a.weight)
            .then_with(|| a.instrument.cmp(&b.instrument))
    });
    let time_series = match range {
        None => None,
        Some(range) => {
            let as_of = query.as_of.unwrap_or(today);
            let signed: BTreeMap<InstrumentId, Decimal> = snapshot
                .weights
                .iter()
                .map(|(i, w)| {
                    let neg = held.signed.get(i).is_some_and(|q| *q < Decimal::ZERO);
                    (i.clone(), if neg { -*w } else { *w })
                })
                .collect();
            match time_series_for(
                &state,
                range,
                as_of,
                signed,
                query.benchmark.as_deref(),
                doc.meta.benchmark.as_deref(),
                held.currency,
            )
            .await
            {
                Ok(dto) => Some(dto),
                Err(response) => return response,
            }
        }
    };
    success(PortfolioRiskResponse {
        portfolio_id: id,
        base_currency: held.currency,
        equity: summary.equity,
        gross_equity: snapshot.invested.amount() + held.cash.max(Decimal::ZERO),
        gross_exposure: snapshot.invested.amount(),
        hhi: snapshot.hhi,
        effective_n: snapshot.effective_n,
        max_single_weight: snapshot.max_single_weight,
        weights,
        sector_weights: snapshot.sector_weights.clone(),
        underlying_weights: snapshot
            .underlying_weights
            .iter()
            .map(|(underlying, weight)| UnderlyingWeightDto {
                underlying: underlying.clone(),
                weight: *weight,
            })
            .collect(),
        short_instruments: held.shorts.iter().cloned().collect(),
        unclassified_instruments: classes.unclassified,
        unmarked_instruments: summary.unmarked_instruments.clone(),
        excluded_accounts: summary.excluded_accounts.clone(),
        cash_clamped: false,
        time_series,
    })
}

/// Daily closes of `id`'s canonical listing over the window.
async fn closes_for(
    state: &AppState,
    id: &InstrumentId,
    start: chrono::NaiveDate,
    end: chrono::NaiveDate,
) -> Option<BTreeMap<chrono::NaiveDate, Decimal>> {
    let to_map =
        |bars: Vec<tantra_market_compute::finance::studies::OhlcvBar>| -> Option<BTreeMap<_, _>> {
            if bars.is_empty() {
                None
            } else {
                Some(bars.into_iter().map(|b| (b.date, b.close)).collect())
            }
        };
    let listing = id.canonical_listing();
    let bars =
        crate::experimental_analysis::load_daily_study_bars(state, &listing, start, end, false)
            .await
            .ok()?;
    to_map(bars)
}

/// Loads bars and computes the time-series risk block off the async workers.
async fn time_series_for(
    state: &AppState,
    range: RiskRangeDto,
    as_of: chrono::NaiveDate,
    signed: BTreeMap<InstrumentId, Decimal>,
    query_benchmark: Option<&str>,
    doc_benchmark: Option<&str>,
    currency: tantra_core::Currency,
) -> Result<TimeSeriesRiskDto, Response> {
    let start = as_of - chrono::Duration::days(range.lookback_days());
    let label = serde_json::to_value(range)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default();
    let mut closes: BTreeMap<InstrumentId, BTreeMap<chrono::NaiveDate, Decimal>> = BTreeMap::new();
    let mut pre_excluded = Vec::new();
    if signed.len() <= MAX_RISK_HOLDINGS {
        for id in signed.keys() {
            match closes_for(state, id, start, as_of).await {
                Some(m) => {
                    closes.insert(id.clone(), m);
                }
                None => pre_excluded.push(ExcludedInstrumentDto {
                    instrument: id.clone(),
                    reason: format!("no_daily_bars: no daily bars in the {label} window"),
                }),
            }
        }
    }
    let requested = [query_benchmark, doc_benchmark]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| (currency == tantra_core::Currency::Inr).then(|| "NSE:NIFTYBEES".to_owned()));
    let mut benchmark: Option<(InstrumentId, BTreeMap<chrono::NaiveDate, Decimal>)> = None;
    let mut missing: Option<String> = None;
    let benchmark_requested = requested.clone().unwrap_or_default();
    match requested {
        None => {
            missing = Some(
                "benchmark_unresolvable: no benchmark requested and no default for this currency"
                    .to_owned(),
            );
        }
        Some(raw) => match crate::experimental_analysis::parse_study_instrument_id(&raw) {
            Err(_) => {
                missing = Some(format!(
                    "benchmark_unresolvable: cannot parse benchmark {raw}"
                ));
            }
            Ok(bid) => match closes_for(state, &bid, start, as_of).await {
                Some(m) => benchmark = Some((bid, m)),
                None => {
                    missing = Some(format!(
                        "benchmark_no_bars: No daily bars for {} in the {label} window.",
                        bid.symbol()
                    ));
                }
            },
        },
    }
    tokio::task::spawn_blocking(move || {
        compute_time_series_risk(&RiskSeriesInput {
            range,
            as_of,
            signed_weights: &signed,
            closes: &closes,
            pre_excluded,
            benchmark_requested,
            benchmark: benchmark.as_ref().map(|(i, m)| (i.clone(), m)),
            benchmark_missing_reason: missing,
        })
    })
    .await
    .map_err(|e| {
        error!(error = %e, "time-series risk task failed");
        failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorDetail::new(
                ErrorCode::InternalError,
                "time-series risk computation failed",
            ),
        )
    })
}

/// Flattens the risk report's maps (not JSON-keyable) into wire lists.
fn gate_report_dto(report: &tantra_risk::ConcentrationReport) -> GateReportDto {
    let weights = |m: &BTreeMap<InstrumentId, tantra_risk::WeightChange>| {
        m.iter()
            .map(|(instrument, w)| GateInstrumentWeightDto {
                instrument: instrument.clone(),
                pre_weight: w.pre_weight,
                post_weight: w.post_weight,
            })
            .collect()
    };
    GateReportDto {
        instruments: weights(&report.instruments),
        underlyings: weights(&report.underlyings),
        sectors: report
            .sectors
            .iter()
            .map(|(sector, w)| GateSectorWeightDto {
                sector: sector.clone(),
                pre_weight: w.pre_weight,
                post_weight: w.post_weight,
            })
            .collect(),
        pre_effective_holdings: report.pre_effective_holdings,
        post_effective_holdings: report.post_effective_holdings,
    }
}

/// `GET /portfolios/{id}/capital-gains`: FIFO-realized delivery-equity gains from the stored
/// trades and their recorded fees (plan 0036 phase 4). Nothing is stored or priced live.
pub(crate) async fn get_portfolio_capital_gains(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
    crate::ApiQuery(query): crate::ApiQuery<CapitalGainsQuery>,
) -> Response {
    use tantra_core::OrderSide;
    use tantra_ledger::capital_gains::{
        CapitalGainsError, GainTerm, IndianFinancialYear, RealizationFill, realize_fifo_with_open,
        summarize_by_financial_year,
    };

    let doc = match stored_document_for(&state, &caller.0, &id).await {
        Ok(d) => d,
        Err(response) => return response,
    };
    let selected = match query.fy.as_deref() {
        None => None,
        Some(raw) => match IndianFinancialYear::parse(raw) {
            Ok(y) => Some(y),
            Err(_) => {
                return unprocessable(
                    format!("fy must look like 2026-27, got {raw}"),
                    json!({"reason": "invalid_financial_year"}),
                );
            }
        },
    };
    let mut ordered: Vec<(usize, chrono::NaiveDate, &tantra_core::FillReport)> = doc
        .trades
        .iter()
        .enumerate()
        .filter(|(_, t)| !t.quantity.value().is_zero())
        .map(|(i, t)| (i, t.timestamp.date_naive(), t))
        .collect();
    ordered.sort_by_key(|(i, date, t)| (*date, matches!(t.side, OrderSide::Sell), *i));
    let mut fills = Vec::with_capacity(ordered.len());
    let mut unrecorded: BTreeSet<InstrumentId> = BTreeSet::new();
    for (_, date, t) in &ordered {
        let charges = match &t.fee_breakdown {
            Some(b) => match b.total() {
                Ok(m) => m.amount(),
                Err(err) => {
                    return unprocessable(
                        format!("fee breakdown is inconsistent: {err}"),
                        json!({"reason": "invalid_trade"}),
                    );
                }
            },
            None => {
                unrecorded.insert(t.instrument.clone());
                t.fee.amount()
            }
        };
        fills.push(RealizationFill {
            instrument: t.instrument.clone(),
            side: t.side,
            trade_date: *date,
            price: t.price.value(),
            quantity: t.quantity.value(),
            charges,
        });
    }
    let (lots, _open) = match realize_fifo_with_open(&fills) {
        Ok(v) => v,
        Err(CapitalGainsError::Oversold {
            instrument,
            date,
            short_by,
        }) => {
            return unprocessable(
                format!("oversold {instrument} on {date} by {short_by}"),
                json!({"reason": "oversold", "instrument": instrument,
                       "date": date.to_string(), "short_by": short_by.to_string()}),
            );
        }
        Err(CapitalGainsError::OutOfOrder { date }) => {
            return unprocessable(
                format!("trade dated {date} is out of order"),
                json!({"reason": "out_of_order", "date": date.to_string()}),
            );
        }
        Err(err) => {
            return unprocessable(err.to_string(), json!({"reason": "invalid_trade"}));
        }
    };
    let summaries = summarize_by_financial_year(&lots);
    let mut years: Vec<IndianFinancialYear> = summaries.iter().map(|s| s.year).collect();
    years.sort();
    years.dedup();
    let chosen = selected.or_else(|| years.last().copied());
    let summary = chosen.map(|y| match summaries.iter().find(|s| s.year == y) {
        Some(s) => FinancialYearGainsDto {
            year: y.label(),
            short_term_gain: s.short_term_gain,
            long_term_gain: s.long_term_gain,
            total_gain: s.total_gain,
            proceeds: s.proceeds,
            cost: s.cost,
            charges: s.charges,
            lot_count: u32::try_from(s.lot_count).unwrap_or(u32::MAX),
        },
        None => FinancialYearGainsDto {
            year: y.label(),
            short_term_gain: Decimal::ZERO,
            long_term_gain: Decimal::ZERO,
            total_gain: Decimal::ZERO,
            proceeds: Decimal::ZERO,
            cost: Decimal::ZERO,
            charges: Decimal::ZERO,
            lot_count: 0,
        },
    });
    let realized_instruments: BTreeSet<&InstrumentId> =
        lots.iter().map(|l| &l.instrument).collect();
    let fees_recorded = !unrecorded.iter().any(|i| realized_instruments.contains(i));
    let lots_dto = lots
        .iter()
        .filter(|l| chosen.is_some_and(|y| IndianFinancialYear::containing(l.sell_date) == y))
        .map(|l| RealizedLotDto {
            instrument: l.instrument.clone(),
            quantity: l.quantity,
            buy_date: l.buy_date,
            sell_date: l.sell_date,
            buy_price: l.buy_price,
            sell_price: l.sell_price,
            buy_charges: l.buy_charges,
            sell_charges: l.sell_charges,
            cost: l.cost,
            proceeds: l.proceeds,
            gain: l.gain,
            holding_days: l.holding_days,
            term: match l.term {
                GainTerm::ShortTerm => "short_term",
                GainTerm::LongTerm => "long_term",
            }
            .to_owned(),
        })
        .collect();
    success(PortfolioCapitalGainsResponse {
        currency: doc.base_currency,
        financial_years: years.iter().map(IndianFinancialYear::label).collect(),
        year: chosen.map(|y| y.label()),
        summary,
        lots: lots_dto,
        fees_recorded,
    })
}

/// Most trades one impact request may carry.
const MAX_IMPACT_TRADES: usize = 50;

fn unprocessable(message: String, context: serde_json::Value) -> Response {
    failure(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorDetail::new(ErrorCode::ValidationInvalidRequest, message).with_context(context),
    )
}

/// `POST /portfolios/{id}/impact`: the what-if concentration delta of proposed trades, plus the
/// pure risk-gate verdict (a refusal is reported in the 200 body, nothing is recorded or sent).
pub(crate) async fn post_portfolio_impact(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
    ApiJson(mut body): ApiJson<PortfolioImpactRequest>,
) -> Response {
    for trade in &mut body.trades {
        trade.instrument = trade.instrument.canonical_listing();
    }
    if body.trades.is_empty() || body.trades.len() > MAX_IMPACT_TRADES {
        return failure(
            StatusCode::BAD_REQUEST,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("trades must hold 1 to {MAX_IMPACT_TRADES} entries"),
            )
            .with_context(json!({"reason": "invalid_trades"})),
        );
    }
    let doc = match stored_document_for(&state, &caller.0, &id).await {
        Ok(d) => d,
        Err(response) => return response,
    };
    let trade_ids: BTreeSet<&InstrumentId> = body.trades.iter().map(|t| &t.instrument).collect();
    let mut wanted: BTreeSet<InstrumentId> = trade_ids.iter().map(|i| (*i).clone()).collect();
    wanted.extend(
        doc.accounts
            .iter()
            .flat_map(|a| a.positions.iter().map(|h| h.position.instrument.clone())),
    );
    let marks = marks_of_ids(&state, wanted.into_iter().collect()).await;
    let summary = value_document(&doc, &marks);
    let held = held_book(&summary);

    // Price every trade: its own price, else the live mark.
    let mut trades = Vec::with_capacity(body.trades.len());
    let mut unmarked = BTreeSet::new();
    for ImpactTradeDto {
        instrument,
        side,
        quantity,
        price,
    } in &body.trades
    {
        let price = match price {
            Some(p) => Some(*p),
            None => marks.get(instrument).and_then(|m| Price::try_new(*m).ok()),
        };
        match price {
            Some(price) => trades.push(ProposedTrade {
                instrument: instrument.clone(),
                side: *side,
                quantity: *quantity,
                price,
            }),
            None => {
                unmarked.insert(instrument.clone());
            }
        }
    }
    if !unmarked.is_empty() {
        return unprocessable(
            "trades without a price need a live mark".to_owned(),
            json!({"reason": "no_mark", "instruments": unmarked}),
        );
    }
    let today = state.clock.now().date_naive();
    let touched: BTreeSet<InstrumentId> = held
        .signed
        .keys()
        .cloned()
        .chain(trade_ids.iter().map(|i| (*i).clone()))
        .collect();
    let classes = classify(&state, touched.into_iter().collect(), today).await;
    let limits = &body.limits;
    let ledger_limits = conc::ConcentrationLimits {
        max_single_name: limits.max_single_instrument_weight.unwrap_or(Decimal::ONE),
        max_sector: limits.max_sector_weight.unwrap_or(Decimal::ONE),
        max_underlying: limits.max_underlying_derivative_exposure,
    };
    let book: BookValuation = signed_book(&held);
    let impact = match conc::compute_signed_impact_delta(
        &book,
        &trades,
        &classes.ledger,
        &ledger_limits,
        None,
        true,
    ) {
        Ok(i) => i,
        Err(err) => return concentration_unavailable(&err),
    };

    let (mut gate_passed, mut gate_report, mut gate_refusal, mut gate_skipped) =
        (None, None, None, None);
    if held.equity <= Decimal::ZERO {
        gate_skipped = Some("portfolio equity is not positive".to_owned());
    } else {
        let currency = held.currency;
        let input = ConcentrationInput {
            holdings: held
                .signed
                .iter()
                .map(|(k, v)| (k.clone(), Money::new(*v, currency)))
                .collect(),
            proposed: trades
                .iter()
                .map(|t| {
                    let value = t.quantity.value() * t.price.value();
                    let signed = match t.side {
                        tantra_core::OrderSide::Buy => value,
                        tantra_core::OrderSide::Sell => -value,
                    };
                    ProposedExposure {
                        instrument: t.instrument.clone(),
                        delta_value: Money::new(signed, currency),
                    }
                })
                .collect(),
            classifications: classes.risk.clone(),
            total_equity: Money::new(held.equity, currency),
        };
        match evaluate_concentration(&input, limits) {
            Ok(report) => {
                gate_passed = Some(true);
                gate_report = Some(gate_report_dto(&report));
            }
            Err(refusal) => {
                gate_passed = Some(false);
                gate_refusal = Some(refusal);
            }
        }
    }
    let unclassified = classes
        .unclassified
        .into_iter()
        .filter(|i| trade_ids.contains(i) || held.signed.contains_key(i))
        .collect();
    success(PortfolioImpactResponse {
        portfolio_id: id,
        delta: impact.delta,
        gate_passed,
        gate_report,
        gate_refusal,
        gate_skipped,
        unclassified_instruments: unclassified,
        cash_clamped: false,
    })
}

/// `POST /portfolios/{id}/rebalance` (gap 0056 item 4): a dry-run equal-weight whole-share
/// rebalance of the stored portfolio over `universe` (default: its long holdings), priced at live
/// marks and computed by `tantra-ledger`. Nothing is traded or stored; a name without a live mark
/// is refused, never priced at a guess.
pub(crate) async fn post_portfolio_rebalance(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
    ApiJson(mut body): ApiJson<PortfolioRebalanceRequest>,
) -> Response {
    for i in &mut body.universe {
        *i = i.canonical_listing();
    }
    use tantra_core::Quantity;
    use tantra_ledger::allocation::{
        RebalanceConfig, prune_unaffordable_first_tranche, rebalance_equal_weight_lot_pool,
    };

    if body.universe.len() > MAX_REBALANCE_UNIVERSE {
        return unprocessable(
            format!("universe must hold at most {MAX_REBALANCE_UNIVERSE} instruments"),
            json!({"reason": "universe_too_large"}),
        );
    }
    if body.lots < Decimal::ZERO || body.lots > Decimal::from(1_000_000u32) {
        return unprocessable(
            "lots must be within 0..=1000000".to_owned(),
            json!({"reason": "invalid_lots"}),
        );
    }
    if body.sip_amount < Decimal::ZERO || body.sip_amount > Decimal::from(1_000_000_000_000u64) {
        return unprocessable(
            "sip_amount must be within 0..=1000000000000".to_owned(),
            json!({"reason": "invalid_sip_amount"}),
        );
    }
    if body.sip_amount > Decimal::ZERO && body.lots > Decimal::ZERO {
        return unprocessable(
            "give either sip_amount or lots, not both".to_owned(),
            json!({"reason": "sip_amount_with_lots"}),
        );
    }
    let doc = match stored_document_for(&state, &caller.0, &id).await {
        Ok(d) => d,
        Err(response) => return response,
    };
    let mut wanted: BTreeSet<InstrumentId> = body.universe.iter().cloned().collect();
    wanted.extend(
        doc.accounts
            .iter()
            .flat_map(|a| a.positions.iter().map(|h| h.position.instrument.clone())),
    );
    let marks = marks_of_ids(&state, wanted.into_iter().collect()).await;
    let summary = value_document(&doc, &marks);
    // Whole-share long quantities across the base-currency accounts; any short refuses.
    let mut held_long: BTreeMap<InstrumentId, Decimal> = BTreeMap::new();
    let mut shorts: BTreeSet<InstrumentId> = BTreeSet::new();
    for account in doc
        .accounts
        .iter()
        .filter(|a| a.currency == doc.base_currency)
    {
        for held in &account.positions {
            let p = &held.position;
            if p.quantity.value().is_zero() {
                continue;
            }
            match p.side {
                tantra_core::PositionSide::Long => {
                    *held_long.entry(p.instrument.clone()).or_default() += p.quantity.value();
                }
                tantra_core::PositionSide::Short => {
                    shorts.insert(p.instrument.clone());
                }
            }
        }
    }
    if !shorts.is_empty() {
        return unprocessable(
            "rebalancing a portfolio with short positions is unsupported".to_owned(),
            json!({"reason": "short_rebalance_unsupported", "instruments": shorts}),
        );
    }
    let universe: BTreeSet<InstrumentId> = if body.universe.is_empty() {
        held_long.keys().cloned().collect()
    } else {
        body.universe.iter().cloned().collect()
    };
    if universe.is_empty() {
        return unprocessable(
            "the universe is empty and the portfolio holds nothing".to_owned(),
            json!({"reason": "empty_universe"}),
        );
    }
    let outside: Vec<&InstrumentId> = held_long
        .keys()
        .filter(|k| !universe.contains(*k))
        .collect();
    if !outside.is_empty() {
        return unprocessable(
            "held instruments must be part of the universe".to_owned(),
            json!({"reason": "held_outside_universe", "instruments": outside}),
        );
    }
    let mut prices: BTreeMap<InstrumentId, Price> = BTreeMap::new();
    let mut unmarked = BTreeSet::new();
    for instrument in &universe {
        match marks.get(instrument).and_then(|m| Price::try_new(*m).ok()) {
            Some(p) if p.value() > Decimal::ZERO => {
                prices.insert(instrument.clone(), p);
            }
            _ => {
                unmarked.insert(instrument.clone());
            }
        }
    }
    if !unmarked.is_empty() {
        return unprocessable(
            "every universe instrument needs a live mark".to_owned(),
            json!({"reason": "no_mark", "instruments": unmarked}),
        );
    }
    let mut held_qty: BTreeMap<InstrumentId, Quantity> = BTreeMap::new();
    for (instrument, qty) in &held_long {
        match Quantity::try_new(*qty) {
            Ok(q) => {
                held_qty.insert(instrument.clone(), q);
            }
            Err(_) => {
                return unprocessable(
                    "invalid held quantity".to_owned(),
                    json!({"reason": "invalid_quantity", "instrument": instrument}),
                );
            }
        }
    }
    let currency = doc.base_currency;
    let cash = Money::new(summary.cash + body.sip_amount, currency);
    let mut ignored: Vec<InstrumentId> = Vec::new();
    if body.ignore_unaffordable {
        // Judge affordability against the whole portfolio's equal-weight target (cash + SIP +
        // current holdings), not new cash alone; on a first tranche nothing is held, so this
        // matches the backtest rule.
        let mut held_value = Decimal::ZERO;
        for (instrument, qty) in &held_qty {
            let Some(price) = prices.get(instrument) else {
                continue;
            };
            match qty
                .value()
                .checked_mul(price.value())
                .and_then(|v| held_value.checked_add(v))
            {
                Some(v) => held_value = v,
                None => {
                    return unprocessable(
                        "portfolio value overflow".to_owned(),
                        json!({"reason": "value_overflow"}),
                    );
                }
            }
        }
        let Some(pool) = cash.amount().checked_add(held_value) else {
            return unprocessable(
                "portfolio value overflow".to_owned(),
                json!({"reason": "value_overflow"}),
            );
        };
        match prune_unaffordable_first_tranche(&prices, Money::new(pool, currency), body.lots) {
            Ok((_, dropped)) => {
                // A held name cannot be dropped: it is priced and rebalanced like the rest.
                for instrument in dropped {
                    if !held_qty.contains_key(&instrument) {
                        prices.remove(&instrument);
                        ignored.push(instrument);
                    }
                }
            }
            Err(err) => return rebalance_failure(&err),
        }
        if prices.is_empty() {
            return unprocessable(
                "every universe instrument is unaffordable".to_owned(),
                json!({"reason": "all_unaffordable"}),
            );
        }
    }
    let fee_port = tantra_runtime_engine::runtime::quant_adapters::india_fee_schedule();
    let config = RebalanceConfig {
        sweep_residual: body.sweep_residual,
        basket_size: None,
    };
    let plan = match rebalance_equal_weight_lot_pool(
        &prices,
        &held_qty,
        cash,
        body.lots,
        fee_port.as_ref(),
        &config,
    ) {
        Ok(p) => p,
        Err(err) => return rebalance_failure(&err),
    };
    if body.execute
        && doc
            .accounts
            .iter()
            .any(|a| a.mode == tantra_core::PortfolioMode::Live)
    {
        return unprocessable(
            "live rebalance execution is not supported; use paper mode".to_owned(),
            json!({"reason": "live_execution_unsupported"}),
        );
    }
    let build_legs = |legs: &BTreeMap<InstrumentId, Quantity>,
                      side: tantra_core::OrderSide|
     -> Result<Vec<RebalanceLegDto>, String> {
        let mut out = Vec::new();
        for (instrument, qty) in legs {
            let Some(p) = prices.get(instrument) else {
                continue;
            };
            let req = tantra_core::FeeEstimateRequest {
                instrument: instrument.clone(),
                instrument_kind: tantra_core::InstrumentKind::Equity,
                side,
                price: *p,
                quantity: *qty,
                product: tantra_core::FeeProduct::Delivery,
                commodity_class: None,
            };
            let fee = fee_port
                .estimate_order_fees(&req)
                .map_err(|e| e.to_string())?;
            out.push(RebalanceLegDto {
                instrument: instrument.clone(),
                quantity: qty.value(),
                price: p.value(),
                fee: tantra_runtime_api::fees::FeeBreakdownDto::try_from_core(&fee)
                    .map_err(|e| e.to_string())?,
            });
        }
        Ok(out)
    };
    let fee_failed = |e: String| {
        unprocessable(
            format!("fee estimate failed: {e}"),
            json!({"reason": "fee_estimate_failed"}),
        )
    };
    let sells = match build_legs(&plan.sells, tantra_core::OrderSide::Sell) {
        Ok(v) => v,
        Err(e) => return fee_failed(e),
    };
    let buys = match build_legs(&plan.buys, tantra_core::OrderSide::Buy) {
        Ok(v) => v,
        Err(e) => return fee_failed(e),
    };

    let mut executed_orders = Vec::new();
    if body.execute {
        let legs = plan
            .sells
            .iter()
            .map(|(inst, qty)| (tantra_core::OrderSide::Sell, "sell", inst, qty))
            .chain(
                plan.buys
                    .iter()
                    .map(|(inst, qty)| (tantra_core::OrderSide::Buy, "buy", inst, qty)),
            );
        for (idx, (side, side_str, instrument, qty)) in legs.enumerate() {
            let client_order_id = format!("rebalance-{id}-{}-{idx}", doc.revision);
            let orders_req = tantra_runtime_api::OrdersRequest {
                instrument_id: Some(instrument.clone()),
                side: Some(if side_str == "buy" {
                    tantra_runtime_api::order_flow::OrderSideDto::Buy
                } else {
                    tantra_runtime_api::order_flow::OrderSideDto::Sell
                }),
                order_type: Some(tantra_runtime_api::OrderKindDto::Market),
                qty: Some(qty.value()),
                price: None,
                tif: Some(tantra_runtime_api::TimeInForceDto::Day),
                client_order_id: Some(client_order_id.clone()),
                product: Some(tantra_core::Product::Delivery),
                trigger_price: None,
                variety: None,
                disclosed_qty: None,
            };
            let resp = crate::orders::post_orders(
                State(Arc::clone(&state)),
                crate::ApiJson(orders_req),
                client_order_id,
                &caller.0,
            )
            .await;
            let status_code = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap_or_default();
            let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
            let (status, order_id, error) = if status_code.is_success() {
                let data = payload.get("data").unwrap_or(&serde_json::Value::Null);
                if data.get("status").and_then(|v| v.as_str()) == Some("queued") {
                    ("queued".to_owned(), None, None)
                } else {
                    let oid = data
                        .get("id")
                        .or_else(|| data.get("order_id"))
                        .and_then(|v| v.as_str())
                        .map(str::to_owned);
                    ("accepted".to_owned(), oid, None)
                }
            } else {
                let msg = payload
                    .get("error")
                    .and_then(|e| e.get("message"))
                    .and_then(|m| m.as_str())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("order failed with status {status_code}"));
                ("rejected".to_owned(), None, Some(msg))
            };
            executed_orders.push(tantra_runtime_api::rebalance::RebalanceOrderResultDto {
                instrument: instrument.clone(),
                side,
                quantity: qty.value(),
                order_id,
                status,
                error,
            });
        }
    }

    success(PortfolioRebalanceResponse {
        revision: doc.revision,
        currency,
        dry_run: !body.execute,
        sip_budget: plan.sip_budget.amount() + body.sip_amount,
        total_equity_before_trades: plan.total_equity_before_trades.amount(),
        per_stock_target: plan.per_stock_target.amount(),
        sells,
        buys,
        target_quantities: plan
            .target_quantities
            .iter()
            .filter_map(|(instrument, qty)| {
                prices.get(instrument).map(|p| RebalanceTargetDto {
                    instrument: instrument.clone(),
                    quantity: qty.value(),
                    price: p.value(),
                })
            })
            .collect(),
        fees: plan.fees.amount(),
        cash_after: plan.cash_after.amount(),
        ignored_unaffordable: ignored,
        unaffordable: plan.unaffordable,
        executed_orders,
    })
}

fn rebalance_failure(err: &AllocationError) -> Response {
    unprocessable(
        format!("rebalance refused: {err}"),
        json!({"reason": "rebalance_invalid"}),
    )
}
