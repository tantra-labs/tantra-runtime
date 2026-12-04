//! Pure DTOs and query validators for the index/universe endpoints
//! (`GET /api/v2/universes`, `GET /api/v2/universes/{id}`).

use std::str::FromStr;

use chrono::NaiveDate;
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tantra_core::{Exchange, InstrumentId};

use crate::wire::{ErrorCode, ErrorDetail};

fn invalid(field: &str, reason: &str, message: impl Into<String>) -> ErrorDetail {
    ErrorDetail::new(ErrorCode::ValidationInvalidRequest, message)
        .with_context(json!({ "field": field, "reason": reason }))
}

fn parse_as_of_date(text: &str) -> Result<NaiveDate, ErrorDetail> {
    let trimmed = text.trim();
    NaiveDate::parse_from_str(trimmed, "%Y-%m-%d").map_err(|_| {
        invalid(
            "as_of",
            "invalid_date",
            format!("as_of {text:?} is not a valid YYYY-MM-DD date"),
        )
    })
}

/// `GET /universes` query parameters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UniversesQuery {
    /// Point-in-time date (`YYYY-MM-DD`); returns active open-ended universes when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// Exact exchange filter (`NSE`, `BSE`, `MCX`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange: Option<String>,
    /// Case-insensitive substring query over `index_id` or `display_name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub q: Option<String>,
}

/// Resolved query filters for `GET /universes`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedUniversesQuery<'a> {
    /// Point-in-time date, if specified.
    pub as_of: Option<NaiveDate>,
    /// Exact exchange filter, if specified.
    pub exchange: Option<Exchange>,
    /// Trimmed non-empty search query, if specified.
    pub q: Option<&'a str>,
}

impl UniversesQuery {
    /// Validates query parameters (`as_of`, `exchange`, `q`).
    pub fn resolve(&self) -> Result<ResolvedUniversesQuery<'_>, ErrorDetail> {
        let as_of = self.as_of.as_deref().map(parse_as_of_date).transpose()?;
        let exchange = match self
            .exchange
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => Some(Exchange::from_str(&raw.to_ascii_uppercase()).map_err(|_| {
                invalid(
                    "exchange",
                    "invalid_exchange",
                    format!("exchange {raw:?} is not one of NSE, BSE or MCX"),
                )
            })?),
            None => None,
        };
        let q = self.q.as_deref().map(str::trim).filter(|s| !s.is_empty());
        Ok(ResolvedUniversesQuery { as_of, exchange, q })
    }
}

/// `GET /universes/{id}` query parameters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UniverseDetailQuery {
    /// Point-in-time date (`YYYY-MM-DD`); returns active open-ended constituents when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
}

impl UniverseDetailQuery {
    /// Validates and parses the optional `as_of` date.
    pub fn resolve_as_of(&self) -> Result<Option<NaiveDate>, ErrorDetail> {
        self.as_of.as_deref().map(parse_as_of_date).transpose()
    }
}

/// Summary of an index universe backed by Lakehouse `reference/index_membership`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UniverseSummaryDto {
    /// Canonical lowercase index identifier (e.g. `nifty50`, `nifty200_alpha30`).
    pub index_id: String,
    /// Human-readable index name, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// Primary constituent listing exchange (e.g. `NSE`).
    pub exchange: Exchange,
    /// Number of active constituents in the snapshot.
    pub member_count: usize,
    /// Earliest constituent `from_date` in the active snapshot (`YYYY-MM-DD`).
    pub earliest_from_date: NaiveDate,
    /// Latest constituent `from_date` in the active snapshot (`YYYY-MM-DD`).
    pub latest_from_date: NaiveDate,
    /// `true` when at least one active constituent carries an explicit index weight.
    pub has_weights: bool,
    /// Data source identifier.
    pub source: String,
}

/// `GET /universes` response body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UniversesResponse {
    /// Active universes matching the query, sorted by `index_id`.
    pub universes: Vec<UniverseSummaryDto>,
    /// Requested point-in-time date (`YYYY-MM-DD`), if supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<NaiveDate>,
    /// Resolved Lakehouse v3 commit SHA backing the dataset, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_commit: Option<String>,
}

/// One constituent member inside `GET /universes/{id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UniverseMemberDto {
    /// Canonical constituent instrument identifier (e.g. `NSE:RELIANCE`).
    pub instrument_id: InstrumentId,
    /// Plain ticker symbol (e.g. `RELIANCE`).
    pub symbol: String,
    /// Exchange series (e.g. `EQ`), if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub series: Option<String>,
    /// ISIN code, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isin: Option<String>,
    /// Sector/industry label, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sector: Option<String>,
    /// Inclusive membership start date (`YYYY-MM-DD`).
    pub from_date: NaiveDate,
    /// Exclusive membership end date (`YYYY-MM-DD`), omitted when open-ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_date: Option<NaiveDate>,
    /// Constituent index weight percentage as an exact `Decimal` string, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<Decimal>,
    /// Data source identifier.
    pub source: String,
}

/// `GET /universes/{id}` response body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UniverseDetailResponse {
    /// Canonical lowercase index identifier.
    pub index_id: String,
    /// Human-readable index name, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// Primary constituent listing exchange.
    pub exchange: Exchange,
    /// Requested point-in-time date (`YYYY-MM-DD`), if supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<NaiveDate>,
    /// Number of active constituents returned.
    pub member_count: usize,
    /// Resolved Lakehouse v3 commit SHA backing the dataset, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_commit: Option<String>,
    /// Active constituents sorted by symbol.
    pub members: Vec<UniverseMemberDto>,
}
