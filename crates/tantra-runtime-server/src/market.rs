//! Handlers for `GET /instruments`, `GET /instruments/{id}`, `GET /bars/{id}`, `GET /quotes`
//! and `GET /depth/{id}`.
//!
//! Each handler resolves its request with the pure functions in `tantra-api`,
//! calls a read port, and answers inside the standard envelope. Failures use
//! the same envelope: 404 for an unknown instrument or an unavailable
//! timeframe, 422 for a bad query, and a port failure maps by kind.

use std::str::FromStr;
use std::sync::Arc;

use axum::{
    async_trait,
    extract::{FromRequestParts, Path, Query, State, rejection::QueryRejection},
    http::{StatusCode, request::Parts},
    response::{IntoResponse, Json, Response},
};
use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, TimeZone, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::sync::OnceLock;
use tantra_core::PortError;
use tantra_core::rust_decimal::Decimal;
use tantra_core::{Bar, Exchange, InstrumentId, Price, Quantity, Timeframe};
use tantra_runtime_api::{
    ApiResponse, BarsQuery, BarsResponse, DepthLevel, DepthQuery, DepthResponse, ErrorCode,
    ErrorDetail, InstrumentsQuery, InstrumentsResponse, QuotesQuery, QuotesResponse,
    ResponseEnvelope, fuzzy_score_instrument, instrument_json, parse_instrument_id,
};
use tantra_runtime_engine::runtime::market_feed::ports::StoreBarRequest;
use tantra_runtime_engine::runtime::market_feed::wire::{BarAggregation, UnixNanos};

use crate::AppState;

/// Converts `tantra-feed`'s own instrument-kind vocabulary (really just
/// `tantra_core::InstrumentKind`, reused as-is by that crate's `Instrument`) to the richer,
/// REST-contract `tantra_runtime_api::wire::InstrumentKind`. Every `tantra_core` variant has a direct
/// match; every core variant maps by name; `Commodity` folds into `Other`.
fn to_api_kind(kind: tantra_core::InstrumentKind) -> tantra_runtime_api::wire::InstrumentKind {
    match kind {
        tantra_core::InstrumentKind::Equity => tantra_runtime_api::wire::InstrumentKind::Equity,
        tantra_core::InstrumentKind::Future => tantra_runtime_api::wire::InstrumentKind::Future,
        tantra_core::InstrumentKind::Option => tantra_runtime_api::wire::InstrumentKind::Option,
        tantra_core::InstrumentKind::Index => tantra_runtime_api::wire::InstrumentKind::Index,
        tantra_core::InstrumentKind::Etf => tantra_runtime_api::wire::InstrumentKind::Etf,
        tantra_core::InstrumentKind::Bond => tantra_runtime_api::wire::InstrumentKind::Bond,
        tantra_core::InstrumentKind::Ipo => tantra_runtime_api::wire::InstrumentKind::Ipo,
        tantra_core::InstrumentKind::Fx => tantra_runtime_api::wire::InstrumentKind::Fx,
        tantra_core::InstrumentKind::MutualFund => {
            tantra_runtime_api::wire::InstrumentKind::MutualFund
        }
        // The wire enum has no `Commodity`.
        tantra_core::InstrumentKind::Commodity | tantra_core::InstrumentKind::Other => {
            tantra_runtime_api::wire::InstrumentKind::Other
        }
    }
}

/// Converts a `tantra-feed` reference-data record (this crate's instrument master port still
/// answers in that shape; see `state.rs`'s module doc) to the `tantra_runtime_api::wire::Instrument`
/// read model `GET /instruments` actually serializes. `lot_size`/`tick_size` are exact
/// `Decimal` on both sides (runtime gap 0024).
fn to_api_instrument(
    instrument: &tantra_runtime_engine::runtime::market_feed::wire::Instrument,
) -> tantra_runtime_api::wire::Instrument {
    tantra_runtime_api::wire::Instrument::new(
        instrument.id().clone(),
        to_api_kind(instrument.kind()),
        instrument.currency(),
        instrument.lot_size(),
        instrument.tick_size(),
    )
}

/// Converts a `tantra-feed` quote (exact `Price`/`Quantity` values, dual `UnixNanos`
/// timestamps) to the `tantra_runtime_api::wire::QuoteTick` `GET /quotes` serializes
/// (`Decimal`-valued, `chrono::DateTime<Utc>`), at the JSON-response boundary.
fn to_api_quote(
    quote: tantra_runtime_engine::runtime::market_feed::wire::QuoteTick,
) -> tantra_runtime_api::wire::QuoteTick {
    tantra_runtime_api::wire::QuoteTick::new(
        quote.instrument_id().clone(),
        quote.bid_price().value(),
        quote.ask_price().value(),
        quote.bid_size().value(),
        quote.ask_size().value(),
        quote.ts_event().to_datetime(),
        quote.ts_init().to_datetime(),
    )
}

/// Fills a `GET /quotes` wire quote's optional session-summary fields (gap 0010,
/// T17.3) from the live-quote store, when the state has one.
///
/// Honest sources only, never fabricated:
/// - `last_price` and `volume` come from the store's live trade snapshot (the
///   same T7.7 last-print/day-volume plumbing the chat `quote` tool reads
///   through [`TradeReader`]): the latest print and the session-day volume.
/// - `prev_close` is the store's dataset-backed reference quote
///   ([`LiveQuoteStore::read_fallback`], the value the price-collar gate
///   measures the live touch against); for a daily-bar catalog that is the
///   previous session's close.
/// - `day_high`/`day_low` have no aggregator in the store yet: broker
///   protocols decode them (`tantra-market` `dhan`/`zerodha` quote payloads),
///   but the feed wire `QuoteTick`/`LiveQuoteStore` do not carry them, so they
///   stay `None` rather than being fabricated.
///
/// Every value is the store's exact `Price`/`Quantity`, passed through unchanged
/// exactly as [`to_api_quote`] does for the top of book.
async fn with_session_summary(
    mut api: tantra_runtime_api::wire::QuoteTick,
    live: &tantra_runtime_engine::runtime::market_feed::LiveQuoteStore,
    id: &InstrumentId,
) -> tantra_runtime_api::wire::QuoteTick {
    use tantra_runtime_engine::runtime::market_feed::ports::TradeReader;
    match live.read_trade_snapshot(id).await {
        Ok(Some(snapshot)) => {
            api.last_price = Some(snapshot.last.price());
            api.volume = Some(snapshot.day_volume);
        }
        // No live print for this instrument yet: the summary fields stay `None`.
        Ok(None) => {}
        // A store read failure must not fail the whole quote answer; leave the
        // summary absent and let the top-of-book quote stand alone.
        Err(e) => tracing::debug!(instrument = %id, "session summary unavailable: {e}"),
    }
    if let Ok(Some(fallback)) = live.read_fallback(id).await {
        api.prev_close = Some(fallback.bid_price());
    }
    api
}

/// Query-string extractor whose rejections are the standard error envelope
/// (`validation_invalid_request`, status 422) rather than axum's plain text.
#[derive(Debug)]
pub struct ApiQuery<T>(pub T);

/// Rejection of [`ApiQuery`].
#[derive(Debug)]
pub struct ApiQueryRejection(QueryRejection);

impl IntoResponse for ApiQueryRejection {
    fn into_response(self) -> Response {
        failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(ErrorCode::ValidationInvalidRequest, self.0.body_text()),
        )
    }
}

#[async_trait]
impl<S, T> FromRequestParts<S> for ApiQuery<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApiQueryRejection;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        Query::<T>::from_request_parts(parts, state)
            .await
            .map(|Query(value)| Self(value))
            .map_err(ApiQueryRejection)
    }
}

/// Hard cap on the bars one `GET /bars/{id}` may return.
///
/// A request selecting more is a 422 (`reason: too_many_rows`); the caller narrows `from`/`to`.
/// There is no pagination.
pub const MAX_BAR_ROWS: usize = 100_000;

/// Rejects a selection of `rows` bars larger than `limit` with a 422-bound detail.
pub(crate) fn check_row_cap(rows: usize, limit: usize) -> Result<(), ErrorDetail> {
    if rows <= limit {
        return Ok(());
    }
    Err(ErrorDetail::new(
        ErrorCode::ValidationInvalidRequest,
        format!(
            "the selection has {rows} bars, over the limit of {limit}; narrow the range with from and to"
        ),
    )
    .with_context(serde_json::json!({
        "field": "to",
        "reason": "too_many_rows",
        "limit": limit,
    })))
}

pub(crate) fn failure(status: StatusCode, detail: ErrorDetail) -> Response {
    let body: ResponseEnvelope<serde_json::Value> = ApiResponse::error(detail);
    (status, Json(body)).into_response()
}

/// Error envelope whose HTTP status is derived from the code (design 0006 section 3).
pub(crate) fn error(detail: ErrorDetail) -> Response {
    let status = StatusCode::from_u16(detail.code.http_status())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    failure(status, detail)
}

pub(crate) fn success<T: serde::Serialize>(data: T) -> Response {
    let body: ResponseEnvelope<T> = ApiResponse::success(data);
    (StatusCode::OK, Json(body)).into_response()
}

pub(crate) fn unprocessable(detail: ErrorDetail) -> Response {
    failure(StatusCode::UNPROCESSABLE_ENTITY, detail)
}

pub(crate) fn instrument_not_found(id: &tantra_core::InstrumentId) -> Response {
    failure(
        StatusCode::NOT_FOUND,
        ErrorDetail::new(ErrorCode::NotFound, format!("instrument {id} not found")),
    )
}

/// Reads one instrument from the master; a port failure becomes `internal_error`.
pub(crate) async fn master_get(
    state: &AppState,
    id: &tantra_core::InstrumentId,
) -> Result<Option<tantra_runtime_engine::runtime::market_feed::wire::Instrument>, ErrorDetail> {
    state
        .instruments
        .get_instrument(id)
        .await
        .map_err(|e| ErrorDetail::new(ErrorCode::InternalError, e.to_string()))
}

/// Maps a port failure to a status and an envelope code.
///
/// Follows `tantra_core::PortErrorKind`: missing or unsupported resources are 404,
/// retryable connection faults and unavailable capabilities are 503, and every other
/// (internal or calculation) failure is a 500.
pub(crate) fn port_failure(error: PortError) -> Response {
    let (status, code) = match &error {
        PortError::Unsupported(_) | PortError::NotFound(_) => {
            (StatusCode::NOT_FOUND, ErrorCode::NotFound)
        }
        PortError::ConnectionFailed(_) | PortError::Timeout | PortError::Unavailable { .. } => (
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::ServiceUnavailable,
        ),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, ErrorCode::InternalError),
    };
    failure(status, ErrorDetail::new(code, error.to_string()))
}

/// `GET /instruments`: instruments passing the query filters, fuzzy-ranked when `q` is set.
pub(crate) async fn get_instruments(
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<InstrumentsQuery>,
) -> Response {
    let resolved = match query.resolve() {
        Ok(resolved) => resolved,
        Err(detail) => return unprocessable(detail),
    };
    match state.instruments.list_instruments().await {
        Ok(mut all) => {
            let mut ranked: Vec<(
                u32,
                &tantra_runtime_engine::runtime::market_feed::wire::Instrument,
            )> = if let Some(q) = resolved.q {
                all.iter()
                    .filter(|instrument| query.matches(instrument.id()))
                    .filter_map(|instrument| {
                        fuzzy_score_instrument(q, instrument.id()).map(|score| (score, instrument))
                    })
                    .collect()
            } else {
                all.sort_by(|a, b| a.id().cmp(b.id()));
                all.iter()
                    .filter(|instrument| query.matches(instrument.id()))
                    .map(|instrument| (0, instrument))
                    .collect()
            };
            if resolved.q.is_some() {
                ranked.sort_by(|(sa, a), (sb, b)| sb.cmp(sa).then_with(|| a.id().cmp(b.id())));
            }
            if let Some(limit) = resolved.limit {
                ranked.truncate(limit);
            }
            let instruments = ranked
                .into_iter()
                .map(|(_, instrument)| instrument_json(&to_api_instrument(instrument)))
                .collect();
            success(InstrumentsResponse { instruments })
        }
        Err(error) => port_failure(error),
    }
}

/// `GET /instruments/{id}`: one instrument, or 404 `instrument_not_found`.
pub(crate) async fn get_instrument_by_id(
    State(state): State<Arc<AppState>>,
    Path(raw): Path<String>,
) -> Response {
    let id = match parse_instrument_id(&raw) {
        Ok(id) => id,
        Err(detail) => return unprocessable(detail),
    };
    match state.instruments.get_instrument(&id).await {
        Ok(Some(instrument)) => success(instrument_json(&to_api_instrument(&instrument))),
        Ok(None) => instrument_not_found(&id),
        Err(error) => port_failure(error),
    }
}

/// `GET /bars/{id}`: bars in ascending `ts_event` over `[from, to)`.
pub(crate) async fn get_bars(
    State(state): State<Arc<AppState>>,
    Path(raw): Path<String>,
    ApiQuery(query): ApiQuery<BarsQuery>,
) -> Response {
    let id = match parse_instrument_id(&raw) {
        Ok(id) => id,
        Err(detail) => return unprocessable(detail),
    };
    let resolved = match query.resolve() {
        Ok(resolved) => resolved,
        Err(detail) => return unprocessable(detail),
    };
    let feed_spec = tantra_runtime_engine::runtime::catalog::to_feed_spec(resolved.spec);
    let tf_key = format!("{}:{:?}", feed_spec.step(), feed_spec.aggregation());
    match state.instruments.get_instrument(&id).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            let has_downloaded = state
                .downloaded_bars
                .read()
                .await
                .contains_key(&(id.to_string(), tf_key));
            if !has_downloaded {
                return instrument_not_found(&id);
            }
        }
        Err(error) => return port_failure(error),
    }
    let request = match StoreBarRequest::new(
        id,
        feed_spec,
        resolved.from.map(UnixNanos::from_datetime),
        resolved.to.map(UnixNanos::from_datetime),
    ) {
        Ok(request) => request,
        Err(error) => return port_failure(error),
    };
    if tantra_runtime_engine::runtime::market_feed::core_interval(feed_spec).is_none() {
        return unprocessable(ErrorDetail::new(
            ErrorCode::ValidationInvalidRequest,
            "bar timeframe has no core timeframe equivalent",
        ));
    }
    match state.bars.read_bars(&request).await {
        Ok(bars) => match check_row_cap(bars.len(), MAX_BAR_ROWS) {
            Ok(()) => success(BarsResponse { bars }),
            Err(detail) => unprocessable(detail),
        },
        Err(error) => port_failure(error),
    }
}

/// `GET /quotes`: the latest (or `as_of`) quote of every instrument the symbols name.
///
/// Symbols expand across venues unless `venue` is set; results are in instrument-id order. A
/// symbol that matches no instrument is a 404 `instrument_not_found`; an instrument with no quote
/// at that time is a 404 `not_found`, so a partial answer is never passed off as
/// complete.
pub(crate) async fn get_quotes(
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<QuotesQuery>,
) -> Response {
    let resolved = match query.resolve() {
        Ok(resolved) => resolved,
        Err(detail) => return unprocessable(detail),
    };
    let mut known = match state.instruments.list_instruments().await {
        Ok(all) => all,
        Err(error) => return port_failure(error),
    };
    known.sort_by(|a, b| a.id().cmp(b.id()));
    let mut wanted = Vec::new();
    for symbol in &resolved.symbols {
        let before = wanted.len();
        wanted.extend(known.iter().map(|instrument| instrument.id()).filter(|id| {
            id.symbol() == *symbol && resolved.venue.as_ref().is_none_or(|v| id.exchange() == *v)
        }));
        if wanted.len() == before {
            return failure(
                StatusCode::NOT_FOUND,
                ErrorDetail::new(
                    ErrorCode::NotFound,
                    format!("no instrument for symbol {symbol}"),
                ),
            );
        }
    }
    wanted.sort();
    wanted.dedup();
    // The live store (when this state has one) supplies the optional session
    // summary fields; `as_of` queries are replay reads answered by the dataset
    // and are never enriched with live data.
    let live = state.live_quotes().cloned();
    let mut quotes = Vec::with_capacity(wanted.len());
    for id in wanted {
        match state
            .quotes
            .read_quote(id, resolved.as_of.map(UnixNanos::from_datetime))
            .await
        {
            Ok(Some(quote)) => {
                let mut api = to_api_quote(quote);
                if resolved.as_of.is_none() {
                    if let Some(live) = &live {
                        api = with_session_summary(api, live, id).await;
                    }
                }
                quotes.push(api);
            }
            Ok(None) => {
                return failure(
                    StatusCode::NOT_FOUND,
                    ErrorDetail::new(
                        ErrorCode::NotFound,
                        format!("no quote for {id} at the requested time"),
                    ),
                );
            }
            Err(error) => return port_failure(error),
        }
    }
    success(QuotesResponse { quotes })
}

/// `GET /depth/{id}`: the order book, or 404 `not_found` when the source has none.
pub(crate) async fn get_depth(
    State(state): State<Arc<AppState>>,
    Path(raw): Path<String>,
    ApiQuery(query): ApiQuery<DepthQuery>,
) -> Response {
    let id = match parse_instrument_id(&raw) {
        Ok(id) => id,
        Err(detail) => return unprocessable(detail),
    };
    let levels = match query.levels() {
        Ok(levels) => levels,
        Err(detail) => return unprocessable(detail),
    };
    match state.instruments.get_instrument(&id).await {
        Ok(Some(_)) => {}
        Ok(None) => return instrument_not_found(&id),
        Err(error) => return port_failure(error),
    }
    match state.depth.read_depth(&id, levels).await {
        Ok(book) => {
            let side = |levels: Vec<(Price, Quantity)>| {
                levels
                    .into_iter()
                    .map(|(price, qty)| DepthLevel {
                        price: price.value(),
                        qty: qty.value(),
                    })
                    .collect()
            };
            success(DepthResponse {
                bids: side(book.bids),
                asks: side(book.asks),
            })
        }
        Err(error) => port_failure(error),
    }
}

// ---------------------------------------------------------------------------
// Phase 3 — market reference data (symbol profile + calendar).
//
// These endpoints are backed by tantra-data's calendar (gap 0001) and
// symbol-profile (gap 0002) ingestion. tantra-data is a Python service and
// is not yet FFI-wired into this Rust REST server, so the stores below are
// populated with illustrative sample data. Once the tantra-data → Rust FFI
// bridge exists, these handlers should read from it instead. The routes and
// response shapes match
// tantra-runtime/docs/plans/0003-trade-journal-and-market-reference-rest-endpoints.md.

/// One symbol profile (vela `public-get-symbol-profile` shape).
#[derive(Debug, Clone, Serialize, Default, schemars::JsonSchema)]
pub struct SymbolProfileDto {
    pub symbol: String,
    pub name: String,
    pub description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ceo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub employees: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub website: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headquarters: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub industry: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sector: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ipo_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub beta: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_dividend: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range_52_week: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub average_volume: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_etf: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_actively_trading: Option<bool>,
}

/// One calendar event (vela calendar shape).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CalendarEventDto {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instrument: Option<String>,
    pub scheduled_at: String,
    pub country: String,
    pub currency: String,
    pub category: String,
    pub event_name: String,
    pub impact_level: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forecast: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prior: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub period_label: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct MarketCalendarResponse {
    pub events: Vec<CalendarEventDto>,
}

/// Sample symbol profiles — placeholder until the tantra-data FFI bridge
/// backs this endpoint with real ingestion (gap 0002).
fn sample_profiles() -> Vec<SymbolProfileDto> {
    vec![
        SymbolProfileDto {
            symbol: "NSE:RELIANCE".to_string(),
            name: "Reliance Industries Ltd.".to_string(),
            description: "Integrated energy and conglomerate.".to_string(),
            ceo: Some("Mukesh Ambani".to_string()),
            sector: Some("Energy".to_string()),
            industry: Some("Oil & Gas".to_string()),
            market_cap: Some("1800000000000.00".to_string()),
            beta: Some("0.95".to_string()),
            is_actively_trading: Some(true),
            ..Default::default()
        },
        SymbolProfileDto {
            symbol: "NSE:TCS".to_string(),
            name: "Tata Consultancy Services".to_string(),
            description: "IT services and consulting.".to_string(),
            sector: Some("Technology".to_string()),
            industry: Some("IT Services".to_string()),
            market_cap: Some("1400000000000.00".to_string()),
            beta: Some("0.78".to_string()),
            is_actively_trading: Some(true),
            ..Default::default()
        },
    ]
}

/// Sample calendar events — placeholder until the tantra-data FFI bridge
/// backs this endpoint with real ingestion (gap 0001).
fn sample_calendar_events() -> Vec<CalendarEventDto> {
    vec![
        CalendarEventDto {
            instrument: Some("NSE:RELIANCE-EQ".to_string()),
            scheduled_at: "2026-11-10T06:30:00Z".to_string(),
            country: "IN".to_string(),
            currency: "INR".to_string(),
            category: "Earnings".to_string(),
            event_name: "Reliance Industries Q3 FY27 Earnings".to_string(),
            impact_level: "High".to_string(),
            actual: None,
            forecast: Some("12400.00".to_string()),
            prior: Some("11850.00".to_string()),
            period_label: Some("Q3 FY27".to_string()),
        },
        CalendarEventDto {
            instrument: None,
            scheduled_at: "2026-11-16T06:00:00Z".to_string(),
            country: "US".to_string(),
            currency: "USD".to_string(),
            category: "Economic".to_string(),
            event_name: "US Retail Sales MoM".to_string(),
            impact_level: "High".to_string(),
            actual: None,
            forecast: Some("0.40".to_string()),
            prior: Some("0.20".to_string()),
            period_label: Some("Oct".to_string()),
        },
    ]
}

static PROFILES: OnceLock<Vec<SymbolProfileDto>> = OnceLock::new();
static CALENDAR_EVENTS: OnceLock<Vec<CalendarEventDto>> = OnceLock::new();

fn profiles_store() -> &'static Vec<SymbolProfileDto> {
    PROFILES.get_or_init(sample_profiles)
}

fn calendar_events_store() -> &'static Vec<CalendarEventDto> {
    CALENDAR_EVENTS.get_or_init(sample_calendar_events)
}

/// `GET /instruments/:id/profile` — company fundamentals.
///
/// Backed by tantra-data's symbol-profile ingestion (gap 0002). Until the
/// tantra-data → Rust FFI bridge is wired, this serves illustrative sample
/// data.
pub(crate) async fn get_symbol_profile(
    State(_state): State<Arc<AppState>>,
    Path(raw): Path<String>,
) -> Response {
    let id = match parse_instrument_id(&raw) {
        Ok(id) => id,
        Err(detail) => return unprocessable(detail),
    };
    let profile = profiles_store().iter().find(|p| p.symbol == id.to_string());
    match profile {
        Some(p) => success(p.clone()),
        None => instrument_not_found(&id),
    }
}

/// `GET /calendar` — economic/earnings/dividends/splits/IPO events.
///
/// Backed by tantra-data's calendar ingestion (gap 0001). Until the
/// tantra-data → Rust FFI bridge is wired, this serves illustrative sample
/// data.
pub(crate) async fn get_market_calendar(
    State(_state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<MarketCalendarQuery>,
) -> Response {
    let events: Vec<CalendarEventDto> = calendar_events_store()
        .iter()
        .filter(|e| {
            if let Some(from) = &query.from {
                if e.scheduled_at.as_str() < from.as_str() {
                    return false;
                }
            }
            if let Some(to) = &query.to {
                if e.scheduled_at.as_str() > to.as_str() {
                    return false;
                }
            }
            if let Some(cat) = &query.category {
                if e.category != *cat {
                    return false;
                }
            }
            true
        })
        .cloned()
        .collect();
    success(MarketCalendarResponse { events })
}

/// `GET /calendar` query parameters.
#[derive(Debug, Deserialize)]
pub struct MarketCalendarQuery {
    #[serde(default)]
    pub from: Option<String>,
    #[serde(default)]
    pub to: Option<String>,
    #[serde(default)]
    pub category: Option<String>,
}

/// `GET /block-deals` response: every matching block/bulk deal.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct BlockDealsResponse {
    /// Schema mirrors the foreign `BlockDeal` as `BlockDealDto` (tantra-runtime gap 0079, plan 0020).
    #[schemars(with = "Vec<tantra_runtime_api::order_flow::BlockDealDto>")]
    pub deals: Vec<tantra_agent_chat_tools::ports::market::BlockDeal>,
}

/// `GET /block-deals` query parameters.
#[derive(Debug, Deserialize)]
pub struct BlockDealsQuery {
    #[serde(default)]
    pub instrument: Option<String>,
    #[serde(default)]
    pub date: Option<String>,
}

/// Parses a canonical `EXCHANGE:SYMBOL` instrument string (the form the `tantra-data`
/// projections store, e.g. `NSE:RELIANCE-EQ`) into the series-free listing [`InstrumentId`]
/// (`NSE:RELIANCE`; the exchange is never changed); rows with an
/// unknown exchange or no symbol are rejected and skipped. The `?instrument` query filter,
/// by contrast, uses the `SYMBOL.EXCHANGE` convention of the other market routes
/// ([`parse_instrument_id`]).
fn parse_projection_instrument(s: &str) -> Option<InstrumentId> {
    let (exchange, symbol) = s.split_once(':')?;
    if symbol.is_empty() {
        return None;
    }
    let exchange = exchange.parse::<Exchange>().ok()?;
    InstrumentId::try_new_listing(exchange, symbol).ok()
}

/// `GET /block-deals` — block/bulk deal disclosures read through the
/// `tantra-data` projections (`{root}/catalog/block_deals`, gap 0005 closed). Calendar-day
/// equality, the same convention the chat adapter's `block_deals` tool uses.
pub(crate) async fn get_block_deals(
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<BlockDealsQuery>,
) -> Response {
    let Some(reader) = &state.block_deals else {
        return error(ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            "no block-deal projections configured",
        ));
    };
    let instrument = match &query.instrument {
        Some(raw) => match parse_instrument_id(raw) {
            Ok(id) => Some(id.canonical_listing()),
            Err(detail) => return unprocessable(detail),
        },
        None => None,
    };
    let date = match &query.date {
        Some(raw) => match chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
            Ok(d) => Some(d),
            Err(_) => {
                return unprocessable(ErrorDetail::new(
                    ErrorCode::ValidationInvalidRequest,
                    format!("invalid date {raw:?}; expected YYYY-MM-DD"),
                ));
            }
        },
        None => None,
    };
    match reader.read() {
        Ok(projections) => {
            let deals: Vec<_> = projections
                .into_iter()
                .filter_map(|p| {
                    Some(tantra_agent_chat_tools::ports::market::BlockDeal {
                        instrument: match parse_projection_instrument(&p.instrument) {
                            Some(id) => id,
                            None => return None,
                        },
                        exchange: p.exchange,
                        client_name: p.client_name,
                        side: p.side.to_lowercase(),
                        category: p.category,
                        quantity: Quantity::try_new(p.quantity).ok()?,
                        price: Price::try_new(p.price).ok()?,
                        trade_date: Utc.from_utc_datetime(
                            &p.trade_date
                                .and_hms_opt(0, 0, 0)
                                .expect("midnight is always valid"),
                        ),
                    })
                })
                .filter(|d| instrument.as_ref().is_none_or(|i| d.instrument == *i))
                .filter(|d| date.is_none_or(|day| d.trade_date.date_naive() == day))
                .collect();
            success(BlockDealsResponse { deals })
        }
        Err(e) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorDetail::new(
                ErrorCode::InternalError,
                format!("failed to read block-deal projections: {e}"),
            ),
        ),
    }
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub(crate) struct BarsDownloadRequest {
    pub instrument_id: String,
    pub timeframe: String,
    pub start_date: String,
    pub end_date: String,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct BarsDownloadResponse {
    pub status: String,
    pub bars_ingested: usize,
    pub message: String,
}

#[derive(Debug, Deserialize)]
struct DownloadedBarJson {
    ts_ns: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
}

/// Parse one downloader row. Yahoo returns float64 prices; they are rounded to 2 dp (paisa)
/// after decimal parsing (runtime gap 0067). `None` for a malformed row.
fn parse_download_row(
    row: &DownloadedBarJson,
    id: &InstrumentId,
    interval: Timeframe,
) -> Option<Bar> {
    let price =
        |s: &str| -> Option<Price> { Price::try_new(Decimal::from_str(s).ok()?.round_dp(2)).ok() };
    Some(Bar {
        instrument: id.clone(),
        interval,
        open: price(&row.open)?,
        high: price(&row.high)?,
        low: price(&row.low)?,
        close: price(&row.close)?,
        volume: Quantity::try_new(Decimal::from_str(&row.volume).ok()?).ok()?,
        timestamp: DateTime::from_timestamp_nanos(row.ts_ns),
    })
}

fn yahoo_ticker_for_instrument(id: &InstrumentId) -> String {
    let sym = id.symbol().to_uppercase();
    match sym.as_str() {
        "NIFTY50" | "NIFTY" => return "^NSEI".to_string(),
        "BANKNIFTY" => return "^NSEBANK".to_string(),
        "INDIAVIX" => return "^INDIAVIX".to_string(),
        "FINNIFTY" => return "NIFTY_FIN_SERVICE.NS".to_string(),
        "MIDCPNIFTY" => return "NIFTY_MID_SELECT.NS".to_string(),
        _ => {}
    }
    match id.exchange() {
        Exchange::Nse => format!("{sym}.NS"),
        Exchange::Bse => format!("{sym}.BO"),
        Exchange::Mcx => match sym.as_str() {
            "GOLD" => "GC=F".to_string(),
            "SILVER" => "SI=F".to_string(),
            "CRUDEOIL" => "CL=F".to_string(),
            _ => format!("{sym}=F"),
        },
        _ => sym,
    }
}

fn parse_download_timeframe(
    tf: &str,
) -> Option<(Timeframe, u32, BarAggregation, &'static str, i64)> {
    match tf.trim().to_ascii_lowercase().as_str() {
        "1m" => Some((Timeframe::M1, 1, BarAggregation::Minute, "1m", 7)),
        "5m" => Some((Timeframe::M5, 5, BarAggregation::Minute, "5m", 59)),
        "15m" => Some((Timeframe::M15, 15, BarAggregation::Minute, "15m", 59)),
        "1h" => Some((Timeframe::H1, 1, BarAggregation::Hour, "1h", 729)),
        "1d" => Some((Timeframe::D1, 1, BarAggregation::Day, "1d", 3650)),
        _ => None,
    }
}

fn resolve_python_bin(lakehouse_root: Option<&std::path::Path>) -> std::path::PathBuf {
    if let Some(root) = lakehouse_root
        && let Some(parent) = root.parent()
    {
        let candidate = parent.join(".venv/bin/python");
        if candidate.is_file() {
            return candidate;
        }
    }
    let cwd_venv = std::path::PathBuf::from(".venv/bin/python");
    if cwd_venv.is_file() {
        return cwd_venv;
    }
    let parent_venv = std::path::PathBuf::from("../.venv/bin/python");
    if parent_venv.is_file() {
        return parent_venv;
    }
    std::path::PathBuf::from("python3")
}

/// Wall-clock cap on the downloader subprocess.
const DOWNLOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
/// Largest downloader stdout accepted before parsing.
const MAX_DOWNLOAD_STDOUT_BYTES: usize = 64 * 1024 * 1024;
/// Concurrent downloader subprocesses allowed process-wide.
const MAX_CONCURRENT_DOWNLOADS: usize = 2;

fn download_slots() -> &'static tokio::sync::Semaphore {
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    SLOTS.get_or_init(|| tokio::sync::Semaphore::new(MAX_CONCURRENT_DOWNLOADS))
}

/// `POST /bars/download`: fetches historical bars via `yfinance` (clamping intraday
/// requests to Yahoo Finance's rolling window) and merges them into `state.downloaded_bars`
/// so `GET /bars/:id` and strategy-loop studies see them immediately.
///
/// Stopgap: yfinance subprocess until tantra-data plan 0013 provides an intraday provider
/// (runtime gap 0067). The subprocess has a timeout, a stdout cap and a process-wide
/// concurrency limit; the overlay is bounded (see `DownloadedBars`).
pub(crate) async fn post_bars_download(
    State(state): State<Arc<AppState>>,
    crate::ApiJson(body): crate::ApiJson<BarsDownloadRequest>,
) -> Response {
    let Ok(parsed_id) = parse_instrument_id(&body.instrument_id) else {
        return failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("invalid instrument_id: {}", body.instrument_id),
            ),
        );
    };
    let Some((tf_enum, step, agg, yf_interval, max_days)) =
        parse_download_timeframe(&body.timeframe)
    else {
        return failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("unsupported timeframe: {}", body.timeframe),
            ),
        );
    };
    let Ok(start_d) = NaiveDate::parse_from_str(body.start_date.trim(), "%Y-%m-%d") else {
        return failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                "invalid start_date (expected YYYY-MM-DD)",
            ),
        );
    };
    let Ok(end_d) = NaiveDate::parse_from_str(body.end_date.trim(), "%Y-%m-%d") else {
        return failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                "invalid end_date (expected YYYY-MM-DD)",
            ),
        );
    };
    let today = state.clock.now().date_naive();
    let clamped_end = if end_d > today { today } else { end_d };
    let earliest_allowed = clamped_end - ChronoDuration::days(max_days);
    let clamped_start = if start_d < earliest_allowed {
        earliest_allowed
    } else {
        start_d
    };
    let end_exclusive = clamped_end + ChronoDuration::days(1);
    let yf_ticker = yahoo_ticker_for_instrument(&parsed_id);
    let python_bin = resolve_python_bin(state.lakehouse_root());

    let py_script = r#"
import json, sys, yfinance as yf
ticker, interval, start_s, end_s = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
df = yf.Ticker(ticker).history(start=start_s, end=end_s, interval=interval, auto_adjust=False)
out = []
if df is not None and not df.empty:
    for ts, row in df.iterrows():
        out.append({
            "ts_ns": int(ts.tz_convert("UTC").timestamp() * 1_000_000_000) if getattr(ts, "tzinfo", None) else int(ts.timestamp() * 1_000_000_000),
            "open": str(row["Open"]),
            "high": str(row["High"]),
            "low": str(row["Low"]),
            "close": str(row["Close"]),
            "volume": str(int(row["Volume"]) if row["Volume"] == row["Volume"] else 0),
        })
print(json.dumps(out))
"#;

    let Ok(_permit) = download_slots().try_acquire() else {
        return failure(
            StatusCode::TOO_MANY_REQUESTS,
            ErrorDetail::new(
                ErrorCode::RateLimited,
                "too many bar downloads in progress; retry shortly",
            ),
        );
    };

    let child = tokio::process::Command::new(&python_bin)
        .kill_on_drop(true)
        .arg("-c")
        .arg(py_script)
        .arg(&yf_ticker)
        .arg(yf_interval)
        .arg(clamped_start.format("%Y-%m-%d").to_string())
        .arg(end_exclusive.format("%Y-%m-%d").to_string())
        .output();
    let output = match tokio::time::timeout(DOWNLOAD_TIMEOUT, child).await {
        Ok(result) => result,
        Err(_) => {
            return failure(
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorDetail::new(ErrorCode::ServiceUnavailable, "bar downloader timed out"),
            );
        }
    };

    let output = match output {
        Ok(o) => o,
        Err(err) => {
            return failure(
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorDetail::new(
                    ErrorCode::ServiceUnavailable,
                    format!("failed to invoke bar downloader: {err}"),
                ),
            );
        }
    };

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorDetail::new(
                ErrorCode::ServiceUnavailable,
                format!("bar download failed for {yf_ticker}: {}", stderr.trim()),
            ),
        );
    }

    if output.stdout.len() > MAX_DOWNLOAD_STDOUT_BYTES {
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorDetail::new(
                ErrorCode::ServiceUnavailable,
                "bar downloader output exceeds the size limit",
            ),
        );
    }

    let raw_rows: Vec<DownloadedBarJson> = match serde_json::from_slice(&output.stdout) {
        Ok(r) => r,
        Err(err) => {
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorDetail::new(
                    ErrorCode::InternalError,
                    format!("malformed downloader payload: {err}"),
                ),
            );
        }
    };

    let mut parsed_bars = Vec::with_capacity(raw_rows.len());
    let mut dropped = 0usize;
    for row in raw_rows {
        match parse_download_row(&row, &parsed_id, tf_enum) {
            Some(bar) => parsed_bars.push(bar),
            None => dropped += 1,
        }
    }
    if dropped > 0 {
        tracing::warn!(dropped, instrument = %parsed_id, "dropped malformed downloaded bar rows");
    }

    let count = parsed_bars.len();
    if count == 0 {
        return failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(
                ErrorCode::NotFound,
                format!(
                    "no {yf_interval} bars returned by upstream provider for {yf_ticker} ({clamped_start} to {clamped_end})"
                ),
            ),
        );
    }

    let key = (parsed_id.to_string(), format!("{step}:{agg:?}"));
    let bars_for_disk = parsed_bars.clone();
    {
        let mut guard = state.downloaded_bars.write().await;
        guard.merge(key, parsed_bars);
    }

    let persisted = if let Some(root) = state.lakehouse_root().map(std::path::Path::to_path_buf) {
        match tokio::task::spawn_blocking(move || -> Result<(), String> {
            let lh = tantra_market_store::Lakehouse::new(&root);
            lh.write_bars(tf_enum, &bars_for_disk)
                .map_err(|e| e.to_string())?;
            if AppState::has_lakehouse_v3(&root) {
                lh.compact_v3(true).map_err(|e| e.to_string())?;
            }
            Ok(())
        })
        .await
        {
            Ok(Ok(())) => true,
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "failed to persist downloaded bars to lakehouse");
                false
            }
            Err(err) => {
                tracing::warn!(error = %err, "lakehouse write task panicked");
                false
            }
        }
    } else {
        false
    };

    let suffix = if persisted {
        " and persisted to Lakehouse"
    } else {
        ""
    };
    let dropped_note = if dropped > 0 {
        format!(" ({dropped} malformed rows dropped)")
    } else {
        String::new()
    };
    success(BarsDownloadResponse {
        status: "downloaded".to_string(),
        bars_ingested: count,
        message: format!(
            "Downloaded {count} {yf_interval} bars for {parsed_id} ({clamped_start} → {clamped_end}){suffix}{dropped_note}."
        ),
    })
}
