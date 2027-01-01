//! OpenAPI 3.1 schema generation for the Tantra REST API.
//!
//! Generates a comprehensive OpenAPI 3.1 document describing all REST endpoints,
//! request/response schemas, authentication schemes, and error responses.
//! Uses `schemars` for JSON Schema generation from Rust types.
//!
//! Public so the route-vs-spec conformance test (`tests/openapi_conformance.rs`)
//! can read the generated document; the structs below mirror the OpenAPI 3.1
//! wire format, so field-level docs add little beyond their names.
#![allow(missing_docs)]

use crate::auth::RouteScope;
use crate::route_table::RouteEntry;
use axum::response::IntoResponse;
use schemars::schema::*;
use schemars::schema_for;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tantra_core::{InstrumentId, OrderSide, OrderStatus, OrderType, Price, Quantity, TimeInForce};
use tantra_risk::{RiskLimits, RiskRefusal};
use tantra_runtime_api::experimental_analysis::{
    ExperimentalCatalogResponse, ExperimentalCorrelationRequest, ExperimentalCorrelationResponse,
    ExperimentalEventStudyRequest, ExperimentalEventStudyResponse, ExperimentalForecastRequest,
    ExperimentalForecastResponse, ExperimentalIntradayRequest, ExperimentalIntradayResponse,
    ExperimentalOptionsOverlayRequest, ExperimentalOptionsOverlayResponse,
    ExperimentalOutlierNewsRequest, ExperimentalOutlierNewsResponse, ExperimentalReturnsRequest,
    ExperimentalReturnsResponse,
};
use tantra_runtime_api::profile::{
    LayoutDocument, LayoutsResponse, Module, ModulesResponse, Profile, ProfileRevision, Source,
};
use tantra_runtime_api::strategy_loop::{
    ExpiryHedgeRequest, ExpiryHedgeResponse, OverlaySceneDto, StrategyLoopRequest,
    StrategyLoopResponse, StrategySweepRequest, StrategySweepResponse,
};
use tantra_runtime_api::wire::{
    BarAggregation, ErrorCode, ErrorDetail, Instrument, InstrumentKind, PortfolioAccount,
    PortfolioHolding, PortfolioPosition, PriceType, QuoteTick, ResponseEnvelope, Trade,
    TradingState,
};

/// OpenAPI 3.1 info block.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenApiInfo {
    pub title: String,
    pub version: String,
    pub description: String,
}

/// OpenAPI 3.1 server object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenApiServer {
    pub url: String,
    pub description: String,
}

/// OpenAPI 3.1 security scheme.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum SecurityScheme {
    Http {
        scheme: String,
        bearer_format: Option<String>,
    },
    ApiKey {
        name: String,
        in_: String,
    },
}

/// OpenAPI 3.1 security requirement.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityRequirement {
    #[serde(flatten)]
    pub scheme: BTreeMap<String, Vec<String>>,
}

/// Complete OpenAPI 3.1 document for the Tantra REST API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenApiDocument {
    pub openapi: String,
    pub info: OpenApiInfo,
    pub servers: Vec<OpenApiServer>,
    pub paths: BTreeMap<String, PathItem>,
    pub components: Components,
    pub tags: Vec<Tag>,
}

/// A single path item in the OpenAPI document.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PathItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub get: Option<Operation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub post: Option<Operation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub put: Option<Operation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<Operation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete: Option<Operation>,
}

/// An OpenAPI operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Operation {
    pub tags: Vec<String>,
    pub summary: String,
    pub operation_id: String,
    pub parameters: Vec<Parameter>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_body: Option<RequestBody>,
    pub responses: BTreeMap<String, Response>,
    pub security: Vec<SecurityRequirement>,
    /// Non-JSON transport marker (`websocket`, `json-rpc`, `sse`); tantra-runtime gap 0079,
    /// plan 0020.
    #[serde(
        rename = "x-tantra-transport",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub transport: Option<String>,
    /// Request-body cap in bytes, from the route registry (POST/PUT/PATCH only).
    #[serde(
        rename = "x-tantra-max-body-bytes",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub max_body_bytes: Option<usize>,
    /// Set in the v2 document for routes superseded by a canonical successor (design 0006 R2a).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deprecated: bool,
}

/// An OpenAPI parameter.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Parameter {
    pub name: String,
    pub r#in: String,
    pub required: bool,
    pub schema: Schema,
}

/// An OpenAPI request body.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestBody {
    pub required: bool,
    pub content: BTreeMap<String, MediaType>,
}

/// An OpenAPI media type.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaType {
    pub schema: Schema,
}

/// An OpenAPI response.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Response {
    pub description: String,
    pub content: BTreeMap<String, MediaType>,
}

/// An OpenAPI tag.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tag {
    pub name: String,
    pub description: String,
}

/// Builds an OpenAPI operation with a JSON request/response body.
fn operation(
    tag: &str,
    summary: &str,
    operation_id: &str,
    parameters: Vec<Parameter>,
    request_body: Option<bool>,
    response_description: &str,
) -> Operation {
    Operation {
        tags: vec![tag.to_string()],
        summary: summary.to_string(),
        operation_id: operation_id.to_string(),
        parameters,
        request_body: request_body.map(|required| RequestBody {
            required,
            content: BTreeMap::from([(
                "application/json".to_string(),
                MediaType {
                    schema: schema_of::<serde_json::Value>(),
                },
            )]),
        }),
        responses: BTreeMap::from([(
            "200".to_string(),
            Response {
                description: response_description.to_string(),
                content: BTreeMap::from([(
                    "application/json".to_string(),
                    MediaType {
                        schema: schema_of::<serde_json::Value>(),
                    },
                )]),
            },
        )]),
        max_body_bytes: None,
        transport: None,
        deprecated: false,
        security: vec![SecurityRequirement {
            scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
        }],
    }
}

fn query_param(name: &str) -> Parameter {
    Parameter {
        name: name.to_string(),
        r#in: "query".to_string(),
        required: false,
        schema: schema_for!(String).schema.into(),
    }
}

fn register_schema<T: schemars::JsonSchema>(schemas: &mut BTreeMap<String, Schema>) -> Schema {
    let root = schemars::schema_for!(T);
    for (name, def) in root.definitions {
        schemas.entry(name).or_insert(def);
    }
    root.schema.into()
}

thread_local! {
    /// Nested definitions collected by [`schema_of`], merged into `components.schemas`.
    static COLLECTED_DEFS: std::cell::RefCell<BTreeMap<String, Schema>> =
        const { std::cell::RefCell::new(BTreeMap::new()) };
}

/// Schema for `T` whose nested `definitions` are collected so they become components
/// (see [`take_collected_defs`]); avoids dangling `#/definitions/<T>` refs.
fn schema_of<T: schemars::JsonSchema>() -> Schema {
    let root = schemars::schema_for!(T);
    COLLECTED_DEFS.with(|d| {
        let mut d = d.borrow_mut();
        for (name, def) in root.definitions {
            d.entry(name).or_insert(def);
        }
    });
    root.schema.into()
}

fn take_collected_defs() -> BTreeMap<String, Schema> {
    COLLECTED_DEFS.with(|d| std::mem::take(&mut *d.borrow_mut()))
}

fn path_param(name: &str) -> Parameter {
    Parameter {
        name: name.to_string(),
        r#in: "path".to_string(),
        required: true,
        schema: schema_for!(String).schema.into(),
    }
}

fn empty_path_item() -> PathItem {
    PathItem {
        get: None,
        post: None,
        put: None,
        patch: None,
        delete: None,
    }
}

fn item_ops(item: &PathItem) -> [(&'static str, Option<&Operation>); 5] {
    [
        ("GET", item.get.as_ref()),
        ("POST", item.post.as_ref()),
        ("PUT", item.put.as_ref()),
        ("PATCH", item.patch.as_ref()),
        ("DELETE", item.delete.as_ref()),
    ]
}

pub use crate::route_table::brace_path;

fn bearer_requirement(scopes: Vec<String>) -> SecurityRequirement {
    SecurityRequirement {
        scheme: BTreeMap::from([("Bearer".to_string(), scopes)]),
    }
}

fn capitalize(word: &str) -> String {
    let mut chars = word.chars();
    match chars.next() {
        Some(c) => c.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

fn camel_words(segment: &str) -> String {
    segment
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(capitalize)
        .collect()
}

/// Default operation for a registry route that has no hand-written metadata.
fn synthesize_operation(entry: &RouteEntry, path: &str) -> Operation {
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let tag = segments
        .first()
        .filter(|s| !s.starts_with('{'))
        .copied()
        .unwrap_or("root");
    let mut id = entry.method.to_lowercase();
    let mut params = Vec::new();
    for seg in &segments {
        match seg.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
            Some(name) => {
                id.push_str("By");
                id.push_str(&camel_words(name));
                params.push(path_param(name));
            }
            None => id.push_str(&camel_words(seg)),
        }
    }
    let has_body = matches!(entry.method, "POST" | "PUT" | "PATCH");
    operation(
        tag,
        &format!("{} {}", entry.method, path),
        &id,
        params,
        has_body.then_some(true),
        "Successful response",
    )
}

/// Rewrites `op` for a non-JSON transport: the `200` response names the transport and carries no
/// JSON content (SSE declares `text/event-stream`), websocket and SSE routes have no request
/// body, and the operation is marked `x-tantra-transport`. A JSON-RPC route keeps a free-form
/// request body. tantra-runtime gap 0079, plan 0020.
fn apply_raw_transport(op: &mut Operation, kind: &str, schemas: &mut BTreeMap<String, Schema>) {
    op.transport = Some(kind.to_string());
    let (description, content) = match kind {
        "websocket" => (
            "WebSocket upgrade (101 Switching Protocols); frames are not described by this spec"
                .to_string(),
            BTreeMap::new(),
        ),
        "sse" => (
            "Server-sent event stream (text/event-stream)".to_string(),
            BTreeMap::from([(
                "text/event-stream".to_string(),
                MediaType {
                    schema: schema_of::<String>(),
                },
            )]),
        ),
        _ => (
            "JSON-RPC 2.0 response (MCP transport); not an API envelope".to_string(),
            BTreeMap::new(),
        ),
    };
    op.responses.clear();
    op.responses.insert(
        "200".to_string(),
        Response {
            description,
            content,
        },
    );
    if kind == "json-rpc" {
        if op.request_body.is_some() {
            op.request_body = Some(RequestBody {
                required: true,
                content: BTreeMap::from([(
                    "application/json".to_string(),
                    MediaType {
                        schema: register_schema::<tantra_runtime_api::profile::FreeFormJson>(
                            schemas,
                        ),
                    },
                )]),
            });
        }
    } else {
        op.request_body = None;
    }
}

/// OpenAPI components (schemas, security schemes, etc.).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Components {
    pub schemas: BTreeMap<String, Schema>,
    pub security_schemes: BTreeMap<String, SecurityScheme>,
}

impl OpenApiDocument {
    /// The hand-written metadata base: per-operation summaries, schemas and parameters keyed by
    /// `{param}` path. These are metadata overrides only; the route registry decides which
    /// operations exist and what security each carries (see [`Self::from_registry`]).
    fn hand_base() -> Self {
        let mut paths = BTreeMap::new();
        let mut schemas = BTreeMap::new();

        // Market data endpoints
        paths.insert(
            "/instruments".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["market".to_string()],
                    summary: "List or fuzzy-search instruments".to_string(),
                    operation_id: "getInstruments".to_string(),
                    parameters: vec![
                        query_param("exchange"),
                        query_param("symbol"),
                        query_param("q"),
                        query_param("limit"),
                    ],
                    request_body: None,
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "List of instruments".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: schema_of::<Vec<InstrumentId>>(),
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );

        paths.insert(
            "/quotes".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["market".to_string()],
                    summary: "Get latest quotes".to_string(),
                    operation_id: "getQuotes".to_string(),
                    parameters: vec![],
                    request_body: None,
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Latest quotes".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: schema_of::<serde_json::Value>(),
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );

        paths.insert(
            "/orders".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["trading".to_string()],
                    summary: "List orders".to_string(),
                    operation_id: "getOrders".to_string(),
                    parameters: vec![],
                    request_body: None,
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "List of orders".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: schema_of::<serde_json::Value>(),
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["trade".to_string()])]),
                    }],
                }),
                post: Some(Operation {
                    tags: vec!["trading".to_string()],
                    summary: "Place a new order".to_string(),
                    operation_id: "postOrders".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: schema_of::<serde_json::Value>(),
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([
                        (
                            "200".to_string(),
                            Response {
                                description: "Order placed".to_string(),
                                content: BTreeMap::from([(
                                    "application/json".to_string(),
                                    MediaType {
                                        schema: schema_of::<serde_json::Value>(),
                                    },
                                )]),
                            },
                        ),
                        (
                            "422".to_string(),
                            Response {
                                description: "Risk refusal or validation error".to_string(),
                                content: BTreeMap::from([(
                                    "application/json".to_string(),
                                    MediaType {
                                        schema: schema_of::<
                                            ResponseEnvelope<
                                                tantra_runtime_api::order_flow::PlaceOrderResponse,
                                            >,
                                        >(),
                                    },
                                )]),
                            },
                        ),
                    ]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["trade".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );

        paths.insert(
            "/portfolio".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["portfolio".to_string()],
                    summary: "Get portfolio".to_string(),
                    operation_id: "getPortfolio".to_string(),
                    parameters: vec![],
                    request_body: None,
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Portfolio state".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: schema_of::<tantra_runtime_api::PortfolioSummaryResponse>(),
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );

        // Trade-performance journal endpoints (/trade-journal/*), backed by
        // tantra-ledger-performance. Journal accounts are distinct from
        // /portfolio/accounts (live OMS/trading accounts).
        paths.insert(
            "/trade-journal/accounts".to_string(),
            PathItem {
                get: Some(operation(
                    "trade-journal",
                    "List journal accounts",
                    "listTradeJournalAccounts",
                    vec![],
                    None,
                    "List of journal accounts",
                )),
                post: Some(operation(
                    "trade-journal",
                    "Create a journal account",
                    "createTradeJournalAccount",
                    vec![],
                    Some(true),
                    "Created journal account",
                )),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/trade-journal/overview".to_string(),
            PathItem {
                get: Some(operation(
                    "trade-journal",
                    "Performance metrics and edge score",
                    "getTradeJournalOverview",
                    vec![
                        query_param("from"),
                        query_param("to"),
                        query_param("compare"),
                    ],
                    None,
                    "Overview metrics and edge score",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/trade-journal/trades".to_string(),
            PathItem {
                get: Some(operation(
                    "trade-journal",
                    "List closed trades with annotations",
                    "listTradeJournalTrades",
                    vec![
                        query_param("from"),
                        query_param("to"),
                        query_param("limit"),
                        query_param("cursor"),
                    ],
                    None,
                    "Cursor-paginated closed trades",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/trade-journal/trades/{id}".to_string(),
            PathItem {
                get: None,
                post: None,
                put: None,
                patch: Some(operation(
                    "trade-journal",
                    "Set a trade's annotation",
                    "patchTradeJournalTrade",
                    vec![path_param("id")],
                    Some(true),
                    "Updated trade annotation",
                )),
                delete: None,
            },
        );
        paths.insert(
            "/trade-journal/calendar".to_string(),
            PathItem {
                get: Some(operation(
                    "trade-journal",
                    "Daily P&L heatmap for a month",
                    "getTradeJournalCalendar",
                    vec![query_param("month")],
                    None,
                    "Monthly P&L calendar",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/trade-journal/notes".to_string(),
            PathItem {
                get: Some(operation(
                    "trade-journal",
                    "List day-keyed journal notes",
                    "listTradeJournalNotes",
                    vec![query_param("account"), query_param("limit")],
                    None,
                    "Journal notes",
                )),
                post: Some(operation(
                    "trade-journal",
                    "Create or replace a journal note",
                    "createTradeJournalNote",
                    vec![],
                    Some(true),
                    "Created journal note",
                )),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/trade-journal/compare".to_string(),
            PathItem {
                get: Some(operation(
                    "trade-journal",
                    "Compare two performances",
                    "compareTradeJournalAccounts",
                    vec![
                        query_param("accountA"),
                        query_param("accountB"),
                        query_param("account"),
                        query_param("mode"),
                    ],
                    None,
                    "Two-sided metrics comparison",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );

        // Market reference data endpoints (instrument profile, calendar, block deals), backed by
        // tantra-data's calendar and symbol-profile ingestion.
        // Meta endpoints (capabilities, health)
        paths.insert(
            "/capabilities".to_string(),
            PathItem {
                get: Some(operation(
                    "meta",
                    "Platform capabilities and endpoint manifest",
                    "getCapabilities",
                    vec![],
                    None,
                    "Capability manifest",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/health".to_string(),
            PathItem {
                get: Some(operation(
                    "meta",
                    "Service health and runtime diagnostics",
                    "getHealth",
                    vec![],
                    None,
                    "Health status",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );

        // Instrument, bar and depth reference reads
        paths.insert(
            "/instruments/{id}".to_string(),
            PathItem {
                get: Some(operation(
                    "market",
                    "Fetch a single instrument reference",
                    "getInstrument",
                    vec![path_param("id")],
                    None,
                    "Instrument reference",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/bars/{id}".to_string(),
            PathItem {
                get: Some(operation(
                    "market",
                    "Historical bars for an instrument",
                    "getBars",
                    vec![
                        path_param("id"),
                        query_param("from"),
                        query_param("to"),
                        query_param("timeframe"),
                    ],
                    None,
                    "Historical bars",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/depth/{id}".to_string(),
            PathItem {
                get: Some(operation(
                    "market",
                    "Order book depth for an instrument",
                    "getDepth",
                    vec![path_param("id")],
                    None,
                    "Order book depth",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/bars".to_string(),
            PathItem {
                get: None,
                post: Some(operation(
                    "market",
                    "Ingest tick/bar data",
                    "postBars",
                    vec![],
                    Some(true),
                    "Ingest acknowledged",
                )),
                put: None,
                patch: None,
                delete: None,
            },
        );

        // Operator trading state
        paths.insert(
            "/trading-state".to_string(),
            PathItem {
                get: Some(operation(
                    "trading",
                    "Read the operator trading state",
                    "getTradingState",
                    vec![],
                    None,
                    "Current trading state",
                )),
                post: None,
                put: Some(operation(
                    "trading",
                    "Transition the operator trading state",
                    "putTradingState",
                    vec![],
                    Some(true),
                    "Updated trading state",
                )),
                patch: None,
                delete: None,
            },
        );

        // User profile endpoints
        paths.insert(
            "/profile".to_string(),
            PathItem {
                get: Some(operation(
                    "profile",
                    "Get the user profile",
                    "getProfile",
                    vec![],
                    None,
                    "User profile",
                )),
                post: None,
                put: Some(operation(
                    "profile",
                    "Replace the user profile",
                    "putProfile",
                    vec![],
                    Some(true),
                    "Updated profile revision",
                )),
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/profile/layouts".to_string(),
            PathItem {
                get: Some(operation(
                    "profile",
                    "List named workbench layouts",
                    "getProfileLayouts",
                    vec![],
                    None,
                    "Named layouts",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/profile/layouts/{name}".to_string(),
            PathItem {
                get: None,
                post: None,
                put: Some(operation(
                    "profile",
                    "Create or replace a named layout",
                    "putProfileLayout",
                    vec![path_param("name")],
                    Some(true),
                    "Layout stored",
                )),
                patch: None,
                delete: Some(operation(
                    "profile",
                    "Delete a named layout",
                    "deleteProfileLayout",
                    vec![path_param("name")],
                    None,
                    "Layout deleted",
                )),
            },
        );
        paths.insert(
            "/profile/modules".to_string(),
            PathItem {
                get: Some(operation(
                    "profile",
                    "List profile modules",
                    "getProfileModules",
                    vec![],
                    None,
                    "Profile modules",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/profile/modules/{id}".to_string(),
            PathItem {
                get: None,
                post: None,
                put: Some(operation(
                    "profile",
                    "Create or replace a profile module",
                    "putProfileModule",
                    vec![path_param("id")],
                    Some(true),
                    "Module stored",
                )),
                patch: None,
                delete: Some(operation(
                    "profile",
                    "Delete a profile module",
                    "deleteProfileModule",
                    vec![path_param("id")],
                    None,
                    "Module deleted",
                )),
            },
        );

        // Portfolio read endpoints
        paths.insert(
            "/portfolio/accounts".to_string(),
            PathItem {
                get: Some(operation(
                    "portfolio",
                    "List portfolio accounts",
                    "getPortfolioAccounts",
                    vec![],
                    None,
                    "Portfolio accounts",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/portfolio/positions".to_string(),
            PathItem {
                get: Some(operation(
                    "portfolio",
                    "Current open positions",
                    "getPortfolioPositions",
                    vec![],
                    None,
                    "Open positions",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/portfolio/holdings".to_string(),
            PathItem {
                get: Some(operation(
                    "portfolio",
                    "Current holdings",
                    "getPortfolioHoldings",
                    vec![],
                    None,
                    "Holdings",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/portfolio/trades".to_string(),
            PathItem {
                get: Some(operation(
                    "portfolio",
                    "Portfolio trade history",
                    "getPortfolioTrades",
                    vec![],
                    None,
                    "Trade history",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        // Report endpoints
        paths.insert(
            "/reports/ledger".to_string(),
            PathItem {
                get: Some(operation(
                    "reports",
                    "General ledger report",
                    "getReportLedger",
                    vec![],
                    None,
                    "Ledger entries",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/reports/tax".to_string(),
            PathItem {
                get: Some(operation(
                    "reports",
                    "Tax report",
                    "getReportTax",
                    vec![],
                    None,
                    "Tax report",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/reports/snapshots".to_string(),
            PathItem {
                get: Some(operation(
                    "reports",
                    "Portfolio snapshots",
                    "getReportSnapshots",
                    vec![],
                    None,
                    "Portfolio snapshots",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/reports/audit".to_string(),
            PathItem {
                get: Some(operation(
                    "reports",
                    "Order and execution audit trail",
                    "getReportAudit",
                    vec![],
                    None,
                    "Audit trail",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/reports/concentration".to_string(),
            PathItem {
                get: Some(operation(
                    "reports",
                    "Portfolio concentration report",
                    "getReportConcentration",
                    vec![],
                    None,
                    "Concentration risk",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/reports/wac".to_string(),
            PathItem {
                get: Some(operation(
                    "reports",
                    "Weighted average cost report",
                    "getReportWac",
                    vec![],
                    None,
                    "Weighted average cost",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/reports/fees".to_string(),
            PathItem {
                get: Some(operation(
                    "reports",
                    "Fees report",
                    "getReportFees",
                    vec![],
                    None,
                    "Fees report",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/reports/equity-curve".to_string(),
            PathItem {
                get: Some(operation(
                    "reports",
                    "Equity curve report",
                    "getReportEquityCurve",
                    vec![],
                    None,
                    "Equity curve",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        // Strategy authoring endpoints
        paths.insert(
            "/strategies".to_string(),
            PathItem {
                get: Some(operation(
                    "strategies",
                    "List compiled strategies",
                    "getStrategies",
                    vec![],
                    None,
                    "Strategy catalog",
                )),
                post: Some(operation(
                    "strategies",
                    "Compile a strategy manifest",
                    "postStrategies",
                    vec![],
                    Some(true),
                    "Compiled strategy",
                )),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/strategies/verify".to_string(),
            PathItem {
                get: None,
                post: Some(operation(
                    "strategies",
                    "Verify a strategy manifest",
                    "postVerifyStrategy",
                    vec![],
                    Some(true),
                    "Verification result",
                )),
                put: None,
                patch: None,
                delete: None,
            },
        );

        // Backtest runs
        paths.insert(
            "/backtests".to_string(),
            PathItem {
                get: Some(operation(
                    "runs",
                    "List backtest runs",
                    "getBacktests",
                    vec![],
                    None,
                    "Backtest runs",
                )),
                post: Some(operation(
                    "runs",
                    "Start a backtest run",
                    "postBacktests",
                    vec![],
                    Some(true),
                    "Backtest run started",
                )),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/backtests/{id}".to_string(),
            PathItem {
                get: Some(operation(
                    "runs",
                    "Backtest run detail",
                    "getBacktestById",
                    vec![path_param("id")],
                    None,
                    "Backtest run",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/backtests/{id}/journal".to_string(),
            PathItem {
                get: Some(operation(
                    "runs",
                    "Backtest run journal",
                    "getBacktestJournal",
                    vec![path_param("id")],
                    None,
                    "Run journal",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/backtests/{id}/events".to_string(),
            PathItem {
                get: Some(operation(
                    "runs",
                    "Backtest run events",
                    "getBacktestEvents",
                    vec![path_param("id")],
                    None,
                    "Run events",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );

        // Sweep runs
        paths.insert(
            "/sweeps".to_string(),
            PathItem {
                get: Some(operation(
                    "runs",
                    "List sweep runs",
                    "getSweeps",
                    vec![],
                    None,
                    "Sweep runs",
                )),
                post: Some(operation(
                    "runs",
                    "Start a parameter sweep run",
                    "postSweeps",
                    vec![],
                    Some(true),
                    "Sweep run started",
                )),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/sweeps/{id}".to_string(),
            PathItem {
                get: Some(operation(
                    "runs",
                    "Sweep run detail",
                    "getSweepById",
                    vec![path_param("id")],
                    None,
                    "Sweep run",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/sweeps/{id}/journal".to_string(),
            PathItem {
                get: Some(operation(
                    "runs",
                    "Sweep run journal",
                    "getSweepJournal",
                    vec![path_param("id")],
                    None,
                    "Run journal",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );

        // Order fills and close-all
        paths.insert(
            "/orders/{id}/fills".to_string(),
            PathItem {
                get: Some(operation(
                    "trading",
                    "Fills for one order",
                    "getOrderFills",
                    vec![path_param("id")],
                    None,
                    "Order fills",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/orders/events".to_string(),
            PathItem {
                get: Some(operation(
                    "trading",
                    "Caller-scoped order row changes after a cursor (live gateway drain)",
                    "getOrderEvents",
                    vec![query_param("after"), query_param("limit")],
                    None,
                    "Order events page",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/positions/close".to_string(),
            PathItem {
                get: None,
                post: Some(operation(
                    "trading",
                    "Close all open positions",
                    "postClosePositions",
                    vec![],
                    Some(true),
                    "Close request accepted",
                )),
                put: None,
                patch: None,
                delete: None,
            },
        );

        // Order approval workflow
        // Experimental-Analysis multi-asset statistical workbench endpoints
        let catalog_resp_schema =
            register_schema::<ResponseEnvelope<ExperimentalCatalogResponse>>(&mut schemas);
        let returns_req_schema = register_schema::<ExperimentalReturnsRequest>(&mut schemas);
        let returns_resp_schema =
            register_schema::<ResponseEnvelope<ExperimentalReturnsResponse>>(&mut schemas);
        let cat_schema = register_schema::<ExperimentalCatalogResponse>(&mut schemas);
        let ret_schema = register_schema::<ExperimentalReturnsResponse>(&mut schemas);
        schemas.insert("ExperimentalCatalogResponse".to_string(), cat_schema);
        schemas.insert(
            "ExperimentalReturnsRequest".to_string(),
            returns_req_schema.clone(),
        );
        schemas.insert("ExperimentalReturnsResponse".to_string(), ret_schema);
        let intraday_req_schema = register_schema::<ExperimentalIntradayRequest>(&mut schemas);
        let intraday_resp_schema =
            register_schema::<ResponseEnvelope<ExperimentalIntradayResponse>>(&mut schemas);
        let intra_schema = register_schema::<ExperimentalIntradayResponse>(&mut schemas);
        let corr_req_schema = register_schema::<ExperimentalCorrelationRequest>(&mut schemas);
        let corr_resp_schema =
            register_schema::<ResponseEnvelope<ExperimentalCorrelationResponse>>(&mut schemas);
        let corr_schema = register_schema::<ExperimentalCorrelationResponse>(&mut schemas);
        schemas.insert(
            "ExperimentalIntradayRequest".to_string(),
            intraday_req_schema.clone(),
        );
        schemas.insert("ExperimentalIntradayResponse".to_string(), intra_schema);
        schemas.insert(
            "ExperimentalCorrelationRequest".to_string(),
            corr_req_schema.clone(),
        );
        schemas.insert("ExperimentalCorrelationResponse".to_string(), corr_schema);
        let ov_req_schema = register_schema::<ExperimentalOptionsOverlayRequest>(&mut schemas);
        let ov_resp_schema =
            register_schema::<ResponseEnvelope<ExperimentalOptionsOverlayResponse>>(&mut schemas);
        let ov_schema = register_schema::<ExperimentalOptionsOverlayResponse>(&mut schemas);
        schemas.insert(
            "ExperimentalOptionsOverlayRequest".to_string(),
            ov_req_schema.clone(),
        );
        schemas.insert("ExperimentalOptionsOverlayResponse".to_string(), ov_schema);

        let fc_req_schema = register_schema::<ExperimentalForecastRequest>(&mut schemas);
        let fc_resp_schema =
            register_schema::<ResponseEnvelope<ExperimentalForecastResponse>>(&mut schemas);
        let fc_schema = register_schema::<ExperimentalForecastResponse>(&mut schemas);
        schemas.insert(
            "ExperimentalForecastRequest".to_string(),
            fc_req_schema.clone(),
        );
        schemas.insert("ExperimentalForecastResponse".to_string(), fc_schema);

        let ev_req_schema = register_schema::<ExperimentalEventStudyRequest>(&mut schemas);
        let ev_resp_schema =
            register_schema::<ResponseEnvelope<ExperimentalEventStudyResponse>>(&mut schemas);
        let ev_schema = register_schema::<ExperimentalEventStudyResponse>(&mut schemas);
        schemas.insert(
            "ExperimentalEventStudyRequest".to_string(),
            ev_req_schema.clone(),
        );
        schemas.insert("ExperimentalEventStudyResponse".to_string(), ev_schema);

        let nw_req_schema = register_schema::<ExperimentalOutlierNewsRequest>(&mut schemas);
        let nw_resp_schema =
            register_schema::<ResponseEnvelope<ExperimentalOutlierNewsResponse>>(&mut schemas);
        let nw_schema = register_schema::<ExperimentalOutlierNewsResponse>(&mut schemas);
        schemas.insert(
            "ExperimentalOutlierNewsRequest".to_string(),
            nw_req_schema.clone(),
        );
        schemas.insert("ExperimentalOutlierNewsResponse".to_string(), nw_schema);

        // Strategy-Loop evaluation, sweep & expiry hedge endpoints (Plan 0015 Phase 3)
        let loop_eval_req_schema = register_schema::<StrategyLoopRequest>(&mut schemas);
        let loop_eval_resp_schema =
            register_schema::<ResponseEnvelope<StrategyLoopResponse>>(&mut schemas);
        let loop_eval_schema = register_schema::<StrategyLoopResponse>(&mut schemas);
        schemas.insert(
            "StrategyLoopRequest".to_string(),
            loop_eval_req_schema.clone(),
        );
        schemas.insert("StrategyLoopResponse".to_string(), loop_eval_schema);

        let loop_sweep_req_schema = register_schema::<StrategySweepRequest>(&mut schemas);
        let loop_sweep_resp_schema =
            register_schema::<ResponseEnvelope<StrategySweepResponse>>(&mut schemas);
        let loop_sweep_schema = register_schema::<StrategySweepResponse>(&mut schemas);
        schemas.insert(
            "StrategySweepRequest".to_string(),
            loop_sweep_req_schema.clone(),
        );
        schemas.insert("StrategySweepResponse".to_string(), loop_sweep_schema);

        let loop_hedge_req_schema = register_schema::<ExpiryHedgeRequest>(&mut schemas);
        let loop_hedge_resp_schema =
            register_schema::<ResponseEnvelope<ExpiryHedgeResponse>>(&mut schemas);
        let loop_hedge_schema = register_schema::<ExpiryHedgeResponse>(&mut schemas);
        schemas.insert(
            "ExpiryHedgeRequest".to_string(),
            loop_hedge_req_schema.clone(),
        );
        schemas.insert("ExpiryHedgeResponse".to_string(), loop_hedge_schema);

        let overlay_scene_schema = register_schema::<OverlaySceneDto>(&mut schemas);
        schemas.insert("OverlaySceneDto".to_string(), overlay_scene_schema);

        paths.insert(
            "/studies/experimental-analysis/catalog".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["experimental-analysis".to_string()],
                    summary: "Multi-asset study catalog and schedule metadata".to_string(),
                    operation_id: "studies_getExperimentalAnalysisCatalog".to_string(),
                    parameters: vec![query_param("asset_class")],
                    request_body: None,
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Multi-asset statistical workbench catalog".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: catalog_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/studies/experimental-analysis/returns".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["experimental-analysis".to_string()],
                    summary:
                        "Evaluate period returns, streaks, Markov, distribution, and outlier study"
                            .to_string(),
                    operation_id: "studies_postExperimentalAnalysisReturns".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: returns_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Complete statistical & outlier returns study".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: returns_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );

        paths.insert(
            "/studies/experimental-analysis/intraday".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["experimental-analysis".to_string()],
                    summary: "Evaluate intraday movement, gaps, 5-day moves, cycle progress & 15m ORB flip".to_string(),
                    operation_id: "studies_postExperimentalAnalysisIntraday".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: intraday_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Intraday, gap, 5-day, cycle-progress & 15m ORB report".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: intraday_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/studies/experimental-analysis/correlation".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["experimental-analysis".to_string()],
                    summary: "Evaluate cross-asset Pearson/Spearman correlation matrix & rolling pair spread".to_string(),
                    operation_id: "studies_postExperimentalAnalysisCorrelation".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: corr_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Cross-asset correlation matrix & rolling spread report".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: corr_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/studies/experimental-analysis/options-overlay".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["experimental-analysis".to_string()],
                    summary: "Evaluate multi-leg F&O options overlay & live bid-ask strike lab"
                        .to_string(),
                    operation_id: "studies_postExperimentalAnalysisOptionsOverlay".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: ov_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Multi-leg options overlay & strike lab report"
                                .to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: ov_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/studies/experimental-analysis/forecast".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["experimental-analysis".to_string()],
                    summary: "Evaluate Markov + volatility regime analog quantile forecast"
                        .to_string(),
                    operation_id: "studies_postExperimentalAnalysisForecast".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: fc_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description:
                                "Markov + volatility analog quantile fan & historical episodes"
                                    .to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: fc_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/studies/experimental-analysis/events".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["experimental-analysis".to_string()],
                    summary: "Evaluate [-20d, +20d] CAR event reaction study for buybacks, earnings, macro & F&O rebalance".to_string(),
                    operation_id: "studies_postExperimentalAnalysisEvents".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: ev_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Benchmark-adjusted CAR[-20d, +20d] event study report".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: ev_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/studies/experimental-analysis/outlier-news".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["experimental-analysis".to_string()],
                    summary:
                        "Retrieve dated archival news, macro releases & filings for outlier windows"
                            .to_string(),
                    operation_id: "studies_postExperimentalAnalysisOutlierNews".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: nw_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Outlier window news, macro calendar & filings items"
                                .to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: nw_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );

        paths.insert(
            "/studies/strategy-loop/evaluate".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["strategy-loop".to_string()],
                    summary: "Evaluate strategy loop pipeline, stop-hunt comparison, expiry hedge, and 6-layer OverlayScene".to_string(),
                    operation_id: "postStrategyLoopEvaluate".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: loop_eval_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Strategy loop evaluation report and 6-layer OverlayScene".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: loop_eval_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/studies/strategy-loop/sweep".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["strategy-loop".to_string()],
                    summary: "Run bounded IS/OOS parameter sweep with Walk-Forward Efficiency and Deflated Sharpe Ratio".to_string(),
                    operation_id: "postStrategyLoopSweep".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: loop_sweep_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Bounded parameter sweep report with baseline vs winner OverlayScene".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: loop_sweep_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/studies/strategy-loop/recommend-hedge".to_string(),
            PathItem {
                get: None,
                post: Some(Operation {
                    tags: vec!["strategy-loop".to_string()],
                    summary: "Synthesize expiry-aware F&O/commodity hedge structures from live option chain and outer-buffer tails".to_string(),
                    operation_id: "postStrategyLoopRecommendHedge".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: BTreeMap::from([(
                            "application/json".to_string(),
                            MediaType {
                                schema: loop_hedge_req_schema,
                            },
                        )]),
                    }),
                    responses: BTreeMap::from([(
                        "200".to_string(),
                        Response {
                            description: "Expiry hedge synthesis across Day, Weekly, Monthly & CommodityCycle horizons".to_string(),
                            content: BTreeMap::from([(
                                "application/json".to_string(),
                                MediaType {
                                    schema: loop_hedge_resp_schema,
                                },
                            )]),
                        },
                    )]),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: vec![SecurityRequirement {
                        scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
                    }],
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );

        // Chat WebSocket upgrade endpoint
        paths.insert(
            "/ws/chat".to_string(),
            PathItem {
                get: Some(operation(
                    "ws",
                    "WebSocket chat stream",
                    "getWsChat",
                    vec![],
                    None,
                    "WebSocket upgrade",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/acp".to_string(),
            PathItem {
                get: Some(operation(
                    "ws",
                    "ACP agent WebSocket (newline-delimited JSON-RPC, one message per text frame)",
                    "getAcp",
                    vec![],
                    None,
                    "WebSocket upgrade",
                )),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
        paths.insert(
            "/mcp".to_string(),
            PathItem {
                get: None,
                post: Some(operation(
                    "mcp",
                    "MCP Streamable-HTTP JSON-RPC (initialize returns Mcp-Session-Id; later calls send it)",
                    "postMcp",
                    vec![],
                    Some(true),
                    "JSON-RPC reply (202 for notifications)",
                )),
                put: None,
                patch: None,
                delete: Some(operation(
                    "mcp",
                    "Close an MCP session (Mcp-Session-Id header)",
                    "deleteMcp",
                    vec![],
                    None,
                    "Session closed",
                )),
            },
        );

        schemas.insert("InstrumentId".to_string(), schema_of::<InstrumentId>());
        schemas.insert("OrderSide".to_string(), schema_of::<OrderSide>());
        schemas.insert("OrderStatus".to_string(), schema_of::<OrderStatus>());
        schemas.insert("OrderType".to_string(), schema_of::<OrderType>());
        schemas.insert("Price".to_string(), schema_of::<Price>());
        schemas.insert("Quantity".to_string(), schema_of::<Quantity>());
        schemas.insert("TimeInForce".to_string(), schema_of::<TimeInForce>());
        schemas.insert("RiskLimits".to_string(), schema_of::<RiskLimits>());
        schemas.insert("RiskRefusal".to_string(), schema_of::<RiskRefusal>());
        schemas.insert("ErrorCode".to_string(), schema_of::<ErrorCode>());
        schemas.insert("ErrorDetail".to_string(), schema_of::<ErrorDetail>());
        schemas.insert("QuoteTick".to_string(), schema_of::<QuoteTick>());
        schemas.insert("Trade".to_string(), schema_of::<Trade>());
        schemas.insert(
            "Position".to_string(),
            schema_of::<tantra_core::PortfolioPosition>(),
        );
        schemas.insert(
            "PortfolioAccount".to_string(),
            schema_of::<PortfolioAccount>(),
        );
        schemas.insert(
            "PortfolioPosition".to_string(),
            schema_of::<PortfolioPosition>(),
        );
        schemas.insert(
            "PortfolioHolding".to_string(),
            schema_of::<PortfolioHolding>(),
        );
        schemas.insert("Instrument".to_string(), schema_of::<Instrument>());
        schemas.insert("InstrumentKind".to_string(), schema_of::<InstrumentKind>());
        schemas.insert("BarAggregation".to_string(), schema_of::<BarAggregation>());
        schemas.insert("PriceType".to_string(), schema_of::<PriceType>());
        schemas.insert("TradingState".to_string(), schema_of::<TradingState>());
        schemas.insert("Profile".to_string(), schema_of::<Profile>());
        schemas.insert("Module".to_string(), schema_of::<Module>());
        schemas.insert("Source".to_string(), schema_of::<Source>());
        schemas.insert("LayoutDocument".to_string(), schema_of::<LayoutDocument>());
        schemas.insert(
            "LayoutsResponse".to_string(),
            schema_of::<LayoutsResponse>(),
        );
        schemas.insert(
            "ModulesResponse".to_string(),
            schema_of::<ModulesResponse>(),
        );
        schemas.insert(
            "ProfileRevision".to_string(),
            schema_of::<ProfileRevision>(),
        );

        let mut security_schemes = BTreeMap::new();
        security_schemes.insert(
            "Bearer".to_string(),
            SecurityScheme::Http {
                scheme: "bearer".to_string(),
                bearer_format: Some("JWT".to_string()),
            },
        );

        Self {
            openapi: "3.1.0".to_string(),
            info: OpenApiInfo {
                title: "Tantra REST API".to_string(),
                version: tantra_runtime_api::API_VERSION.to_string(),
                description:
                    "Tantra trading platform REST API with JWT authentication and OpenAPI 3.1"
                        .to_string(),
            },
            servers: vec![OpenApiServer {
                url: "http://localhost:8080".to_string(),
                description: "Tantra API server".to_string(),
            }],
            paths,
            components: Components {
                schemas,
                security_schemes,
            },
            tags: vec![
                Tag {
                    name: "market".to_string(),
                    description: "Market data endpoints (instruments, quotes, bars, depth)"
                        .to_string(),
                },
                Tag {
                    name: "trading".to_string(),
                    description: "Trading endpoints (orders, positions)".to_string(),
                },
                Tag {
                    name: "portfolio".to_string(),
                    description: "Portfolio endpoints (holdings, accounts, trades)".to_string(),
                },
                Tag {
                    name: "meta".to_string(),
                    description: "Meta endpoints (schema, health, capabilities)".to_string(),
                },
                Tag {
                    name: "trade-journal".to_string(),
                    description:
                        "Trade-performance journal (annotations, metrics, calendar, comparison)"
                            .to_string(),
                },
                Tag {
                    name: "market-reference".to_string(),
                    description: "Market reference data (symbol profile, economic calendar)"
                        .to_string(),
                },
                Tag {
                    name: "reports".to_string(),
                    description:
                        "Ledger, tax, fees, audit, concentration, WAC and equity-curve reports"
                            .to_string(),
                },
                Tag {
                    name: "profile".to_string(),
                    description: "User profile (layouts, modules, watchlists)".to_string(),
                },
                Tag {
                    name: "runs".to_string(),
                    description: "Backtest and parameter sweep runs, journals".to_string(),
                },
                Tag {
                    name: "strategies".to_string(),
                    description: "Strategy authoring (catalog, compile, verify)".to_string(),
                },
                Tag {
                    name: "experimental-analysis".to_string(),
                    description: "Multi-asset statistical & event study workbench".to_string(),
                },
                Tag {
                    name: "strategy-loop".to_string(),
                    description: "Composable strategy loop evaluation, bounded parameter sweeps, 6-layer OverlayScene, and F&O expiry hedges".to_string(),
                },
                Tag {
                    name: "screener".to_string(),
                    description: "AST-filtered stock screening".to_string(),
                },
                Tag {
                    name: "ws".to_string(),
                    description: "WebSocket streaming endpoints".to_string(),
                },
                Tag {
                    name: "approval".to_string(),
                    description: "Order approval workflow (queue, approve, reject)".to_string(),
                },
                Tag {
                    name: "chat".to_string(),
                    description: "Caller- and workspace-scoped conversational chat threads".to_string(),
                },
            ],
        }
    }

    /// Hand-written metadata overrides: `(paths, schemas)` keyed by `{param}` path, including the
    /// v2 `/studies/*` aliases and library operations.
    fn hand_written() -> (BTreeMap<String, PathItem>, BTreeMap<String, Schema>) {
        let mut base = Self::hand_base();
        base.add_study_hand_ops();
        base.add_v2_chat_thread_paths();
        base.add_v2_options_chain_paths();
        base.add_v2_derivatives_lab_paths();
        base.add_v2_universes_paths();
        base.add_v2_screener_rebalance_paths();
        base.add_v2_trade_plan_path();
        (base.paths, base.components.schemas)
    }

    /// Generate the OpenAPI 3.1 document for the Tantra REST API (`/api/v2`).
    pub fn generate() -> Self {
        let mut doc = Self::from_registry();
        doc.info.title = "Tantra REST API v2".to_string();
        doc.info.version = "2.0.0".to_string();
        doc.info.description = "Tantra trading platform REST API v2".to_string();
        doc.servers = vec![OpenApiServer {
            url: "/api/v2".to_string(),
            description: "Tantra REST API v2".to_string(),
        }];
        doc
    }

    /// Hand-written operations that have no route in the registry (`/api/v2`), as
    /// `"METHOD path"`. Must be empty; a conformance test enforces it.
    #[doc(hidden)]
    pub fn phantom_operations() -> Vec<String> {
        let (api, _root) = crate::registry_parts();
        let routes: std::collections::BTreeSet<(String, String)> = api
            .iter()
            .map(|e| (e.method.to_string(), brace_path(e.path)))
            .collect();
        let (paths, _) = Self::hand_written();
        let mut out = Vec::new();
        for (path, item) in &paths {
            for (method, op) in item_ops(item) {
                if op.is_some() && !routes.contains(&(method.to_string(), path.clone())) {
                    out.push(format!("{method} {path}"));
                }
            }
        }
        out
    }

    /// Build the document by walking the route registry: one operation per served route,
    /// security taken from the route's scope, hand-written metadata used where it exists,
    /// and route-attached [`crate::RouteMeta`] overrides applied on top.
    pub fn from_registry() -> Self {
        let mut doc = Self::hand_base();
        let (hand_paths, mut hand_schemas) = Self::hand_written();
        let (entries, _root) = crate::registry_parts();
        let mut paths: BTreeMap<String, PathItem> = BTreeMap::new();
        let store_named_root = |schemas: &mut BTreeMap<String, Schema>, schema: &Schema| {
            if let Schema::Object(obj) = schema
                && let Some(meta) = obj.metadata.as_ref()
                && let Some(title) = meta.title.as_ref()
            {
                schemas
                    .entry(title.clone())
                    .or_insert_with(|| schema.clone());
            }
        };
        for entry in &entries {
            let path = brace_path(entry.path);
            let hand = hand_paths.get(&path).and_then(|item| {
                item_ops(item)
                    .into_iter()
                    .find(|(m, _)| *m == entry.method)
                    .and_then(|(_, op)| op.cloned())
            });
            let mut op = hand.unwrap_or_else(|| synthesize_operation(entry, &path));
            if let Some(id) = entry.meta.operation_id {
                op.operation_id = id.to_string();
            }
            if let Some(summary) = entry.meta.summary {
                op.summary = summary.to_string();
            }
            if let Some(tag) = entry.meta.tag {
                op.tags = vec![tag.to_string()];
            }
            if let Some(f) = entry.meta.request_schema {
                let schema = f(&mut hand_schemas);
                store_named_root(&mut hand_schemas, &schema);
                op.request_body = Some(RequestBody {
                    required: true,
                    content: BTreeMap::from([(
                        "application/json".to_string(),
                        MediaType { schema },
                    )]),
                });
            }
            if let Some(f) = entry.meta.response_schema {
                let schema = f(&mut hand_schemas);
                store_named_root(&mut hand_schemas, &schema);
                let description = entry.meta.response_description.unwrap_or("OK").to_string();
                let content =
                    BTreeMap::from([("application/json".to_string(), MediaType { schema })]);
                let status = entry.meta.response_status.unwrap_or("200");
                if status != "200" {
                    op.responses.remove("200");
                }
                match op.responses.get_mut(status) {
                    Some(resp) => {
                        resp.description = description;
                        resp.content = content;
                    }
                    None => {
                        op.responses.insert(
                            status.to_string(),
                            Response {
                                description,
                                content,
                            },
                        );
                    }
                }
            }
            if entry.meta.no_request_body {
                op.request_body = None;
            }
            if let Some(kind) = entry.meta.transport {
                apply_raw_transport(&mut op, kind, &mut hand_schemas);
            }
            op.security = match entry.scope {
                RouteScope::Public => vec![],
                RouteScope::Required(s) => vec![bearer_requirement(vec![s.to_string()])],
                RouteScope::Authenticated => vec![bearer_requirement(vec![])],
            };
            op.max_body_bytes = entry.body_limit;
            let item = paths.entry(path).or_insert_with(empty_path_item);
            match entry.method {
                "GET" => item.get = Some(op),
                "POST" => item.post = Some(op),
                "PUT" => item.put = Some(op),
                "PATCH" => item.patch = Some(op),
                "DELETE" => item.delete = Some(op),
                _ => {}
            }
        }
        doc.paths = paths;
        doc.components.schemas = hand_schemas;
        for (name, def) in take_collected_defs() {
            doc.components.schemas.entry(name).or_insert(def);
        }
        doc
    }

    /// Serialize the v2 spec to pretty JSON (the checked-in artifact format).
    pub fn v2_json() -> String {
        serde_json::to_string_pretty(&Self::generate()).unwrap_or_default()
    }

    /// Serialize the generated OpenAPI 3.1 document as a JSON `Value`,
    /// suitable for writing to a file (`tantra schema --openapi`).
    pub fn openapi_json() -> serde_json::Value {
        serde_json::to_value(Self::generate()).unwrap_or(serde_json::Value::Null)
    }

    /// Registers the v2-only canonical study routes: the library/signal-study surface and the
    /// `/studies/experimental-analysis/*` operations.
    fn add_study_hand_ops(&mut self) {
        use crate::library_routes::{IndicatorComputeRequest, SignalStudyRequest};
        let bearer = || {
            vec![SecurityRequirement {
                scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
            }]
        };
        let json_content = |schema: Schema| {
            BTreeMap::from([("application/json".to_string(), MediaType { schema })])
        };
        let responses = |schema: Schema| {
            BTreeMap::from([(
                "200".to_string(),
                Response {
                    description: "Response envelope".to_string(),
                    content: json_content(schema),
                },
            )])
        };
        let any_schema: Schema = schema_of::<serde_json::Value>();
        let compute_req = register_schema::<IndicatorComputeRequest>(&mut self.components.schemas);
        let study_req = register_schema::<SignalStudyRequest>(&mut self.components.schemas);

        let empty = || PathItem {
            get: None,
            post: None,
            put: None,
            patch: None,
            delete: None,
        };
        let mut search = empty();
        search.get = Some(Operation {
            tags: vec!["library".to_string()],
            summary: "Search the indicator/study library".to_string(),
            operation_id: "getStudiesLibraryEntries".to_string(),
            parameters: vec![
                query_param("query"),
                query_param("kind"),
                query_param("family"),
                query_param("limit"),
            ],
            request_body: None,
            responses: responses(any_schema.clone()),
            max_body_bytes: None,
            transport: None,
            deprecated: false,
            security: bearer(),
        });
        self.paths
            .insert("/studies/library/entries".to_string(), search);
        let mut describe = empty();
        describe.get = Some(Operation {
            tags: vec!["library".to_string()],
            summary: "Describe one library entry (markdown or json)".to_string(),
            operation_id: "getStudiesLibraryEntry".to_string(),
            parameters: vec![
                Parameter {
                    name: "id".to_string(),
                    r#in: "path".to_string(),
                    required: true,
                    schema: schema_for!(String).schema.into(),
                },
                query_param("format"),
            ],
            request_body: None,
            responses: responses(any_schema.clone()),
            max_body_bytes: None,
            transport: None,
            deprecated: false,
            security: bearer(),
        });
        self.paths
            .insert("/studies/library/entries/{id}".to_string(), describe);
        for (path, op_id, summary, req) in [
            (
                "/studies/indicators/compute",
                "postStudiesIndicatorsCompute",
                "Compute a library indicator over bars",
                compute_req,
            ),
            (
                "/studies/signal-study",
                "postStudiesSignalStudy",
                "Run a signal event study",
                study_req,
            ),
        ] {
            let mut item = empty();
            item.post = Some(Operation {
                tags: vec!["library".to_string()],
                summary: summary.to_string(),
                operation_id: op_id.to_string(),
                parameters: vec![],
                request_body: Some(RequestBody {
                    required: true,
                    content: json_content(req),
                }),
                responses: responses(any_schema.clone()),
                max_body_bytes: None,
                transport: None,
                deprecated: false,
                security: bearer(),
            });
            self.paths.insert(path.to_string(), item);
        }
    }

    /// Registers the v2-only caller/workspace-scoped `/chat/threads*` REST routes
    /// and component schemas (`gap 0014`).
    fn add_v2_chat_thread_paths(&mut self) {
        use crate::chat_threads::{
            ChatThreadDetailDto, ChatThreadDto, ChatThreadMessageDto, ChatThreadsListDto,
            CreateChatThreadRequest, DeleteChatThreadResponse, PatchChatThreadRequest,
        };
        let bearer = || {
            vec![SecurityRequirement {
                scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
            }]
        };
        let json_content = |schema: Schema| {
            BTreeMap::from([("application/json".to_string(), MediaType { schema })])
        };
        let responses = |description: &str, schema: Schema| {
            BTreeMap::from([(
                "200".to_string(),
                Response {
                    description: description.to_string(),
                    content: json_content(schema),
                },
            )])
        };

        let list_schema =
            register_schema::<ResponseEnvelope<ChatThreadsListDto>>(&mut self.components.schemas);
        let thread_schema =
            register_schema::<ResponseEnvelope<ChatThreadDto>>(&mut self.components.schemas);
        let detail_schema =
            register_schema::<ResponseEnvelope<ChatThreadDetailDto>>(&mut self.components.schemas);
        let delete_schema = register_schema::<ResponseEnvelope<DeleteChatThreadResponse>>(
            &mut self.components.schemas,
        );
        let create_req_schema =
            register_schema::<CreateChatThreadRequest>(&mut self.components.schemas);
        let patch_req_schema =
            register_schema::<PatchChatThreadRequest>(&mut self.components.schemas);

        for (name, schema) in [
            ("ChatThreadDto", schema_of::<ChatThreadDto>()),
            ("ChatThreadsListDto", schema_of::<ChatThreadsListDto>()),
            ("ChatThreadMessageDto", schema_of::<ChatThreadMessageDto>()),
            ("ChatThreadDetailDto", schema_of::<ChatThreadDetailDto>()),
            (
                "CreateChatThreadRequest",
                schema_of::<CreateChatThreadRequest>(),
            ),
            (
                "PatchChatThreadRequest",
                schema_of::<PatchChatThreadRequest>(),
            ),
            (
                "DeleteChatThreadResponse",
                schema_of::<DeleteChatThreadResponse>(),
            ),
        ] {
            self.components.schemas.insert(name.to_string(), schema);
        }

        if !self.tags.iter().any(|t| t.name == "chat") {
            self.tags.push(Tag {
                name: "chat".to_string(),
                description: "Caller- and workspace-scoped conversational chat threads".to_string(),
            });
        }

        self.paths.insert(
            "/chat/threads".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["chat".to_string()],
                    summary: "List persisted chat threads for the authenticated caller".to_string(),
                    operation_id: "getChatThreads".to_string(),
                    parameters: vec![
                        query_param("workspace"),
                        query_param("archived"),
                        query_param("limit"),
                    ],
                    request_body: None,
                    responses: responses("List of caller-owned chat threads", list_schema),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: bearer(),
                }),
                post: Some(Operation {
                    tags: vec!["chat".to_string()],
                    summary: "Create a new caller- and workspace-scoped chat thread".to_string(),
                    operation_id: "postChatThread".to_string(),
                    parameters: vec![],
                    request_body: Some(RequestBody {
                        required: true,
                        content: json_content(create_req_schema),
                    }),
                    responses: responses("Created chat thread metadata", thread_schema.clone()),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: bearer(),
                }),
                put: None,
                patch: None,
                delete: None,
            },
        );

        self.paths.insert(
            "/chat/threads/{id}".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["chat".to_string()],
                    summary: "Fetch a single chat thread and its persisted messages".to_string(),
                    operation_id: "getChatThread".to_string(),
                    parameters: vec![path_param("id"), query_param("workspace")],
                    request_body: None,
                    responses: responses("Thread metadata and message history", detail_schema),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: bearer(),
                }),
                post: None,
                put: None,
                patch: Some(Operation {
                    tags: vec!["chat".to_string()],
                    summary: "Update title, archived flag, or model on a chat thread".to_string(),
                    operation_id: "patchChatThread".to_string(),
                    parameters: vec![path_param("id"), query_param("workspace")],
                    request_body: Some(RequestBody {
                        required: true,
                        content: json_content(patch_req_schema),
                    }),
                    responses: responses("Updated chat thread metadata", thread_schema),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: bearer(),
                }),
                delete: Some(Operation {
                    tags: vec!["chat".to_string()],
                    summary: "Permanently delete a chat thread and its messages".to_string(),
                    operation_id: "deleteChatThread".to_string(),
                    parameters: vec![path_param("id"), query_param("workspace")],
                    request_body: None,
                    responses: responses("Deleted chat thread acknowledgement", delete_schema),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: bearer(),
                }),
            },
        );
    }

    /// Registers the v2-only `/options/chain` route and component schemas (`gap 0016`).
    fn add_v2_options_chain_paths(&mut self) {
        use tantra_runtime_api::options_chain::{
            AtmIvSource, LegValueProvenance, OptionChainRowDto, OptionChainSource, OptionExpiryDto,
            OptionLegSnapshotDto, OptionsChainResponse, SpotSource,
        };
        let bearer = || {
            vec![SecurityRequirement {
                scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
            }]
        };
        let json_content = |schema: Schema| {
            BTreeMap::from([("application/json".to_string(), MediaType { schema })])
        };
        let responses = |description: &str, schema: Schema| {
            BTreeMap::from([(
                "200".to_string(),
                Response {
                    description: description.to_string(),
                    content: json_content(schema),
                },
            )])
        };

        let resp_schema =
            register_schema::<ResponseEnvelope<OptionsChainResponse>>(&mut self.components.schemas);
        for (name, schema) in [
            ("OptionsChainResponse", schema_of::<OptionsChainResponse>()),
            ("OptionChainRowDto", schema_of::<OptionChainRowDto>()),
            ("OptionLegSnapshotDto", schema_of::<OptionLegSnapshotDto>()),
            ("OptionExpiryDto", schema_of::<OptionExpiryDto>()),
            ("OptionChainSource", schema_of::<OptionChainSource>()),
            ("LegValueProvenance", schema_of::<LegValueProvenance>()),
            ("AtmIvSource", schema_of::<AtmIvSource>()),
            ("SpotSource", schema_of::<SpotSource>()),
        ] {
            self.components.schemas.insert(name.to_string(), schema);
        }

        self.paths.insert(
            "/options/chain".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["market".to_string()],
                    summary:
                        "Live multi-expiry option chain with OI, IV, Greeks, PCR, and Max Pain"
                            .to_string(),
                    operation_id: "getOptionsChain".to_string(),
                    parameters: vec![
                        Parameter {
                            name: "symbol".to_string(),
                            r#in: "query".to_string(),
                            required: true,
                            schema: schema_for!(String).schema.into(),
                        },
                        query_param("expiry"),
                        query_param("as_of"),
                    ],
                    request_body: None,
                    responses: responses(
                        "Multi-expiry option chain snapshot inside the v2 envelope",
                        resp_schema,
                    ),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: bearer(),
                }),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
    }

    /// Registers the v2-only `/options/oi-timeseries` and `/futures/buildup-cycle` routes
    /// (`gap 0046`).
    fn add_v2_derivatives_lab_paths(&mut self) {
        use tantra_runtime_api::derivatives_lab::{
            BuildupPhaseDto, DerivativesSource, FuturesBuildupCycleResponse, FuturesCycleDto,
            FuturesCycleRegimeDto, FuturesHeatmapEntryDto, FuturesHeatmapResponse,
            FuturesSessionDto, OptionsOiPointDto, OptionsOiTimeseriesResponse,
            SectorBuildupSummaryDto, SmartOiBreakoutDto, SmartOiDto, SmartOiSideDto,
            SmartOiZoneDto,
        };
        let bearer = || {
            vec![SecurityRequirement {
                scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
            }]
        };
        let json_content = |schema: Schema| {
            BTreeMap::from([("application/json".to_string(), MediaType { schema })])
        };
        let responses = |description: &str, schema: Schema| {
            BTreeMap::from([(
                "200".to_string(),
                Response {
                    description: description.to_string(),
                    content: json_content(schema),
                },
            )])
        };
        let oi_schema = register_schema::<ResponseEnvelope<OptionsOiTimeseriesResponse>>(
            &mut self.components.schemas,
        );
        let fut_schema = register_schema::<ResponseEnvelope<FuturesBuildupCycleResponse>>(
            &mut self.components.schemas,
        );
        let heatmap_schema = register_schema::<ResponseEnvelope<FuturesHeatmapResponse>>(
            &mut self.components.schemas,
        );
        for (name, schema) in [
            (
                "OptionsOiTimeseriesResponse",
                schema_of::<OptionsOiTimeseriesResponse>(),
            ),
            ("OptionsOiPointDto", schema_of::<OptionsOiPointDto>()),
            ("SmartOiDto", schema_of::<SmartOiDto>()),
            ("SmartOiZoneDto", schema_of::<SmartOiZoneDto>()),
            ("SmartOiBreakoutDto", schema_of::<SmartOiBreakoutDto>()),
            ("SmartOiSideDto", schema_of::<SmartOiSideDto>()),
            ("DerivativesSource", schema_of::<DerivativesSource>()),
            (
                "FuturesBuildupCycleResponse",
                schema_of::<FuturesBuildupCycleResponse>(),
            ),
            ("FuturesSessionDto", schema_of::<FuturesSessionDto>()),
            ("FuturesCycleDto", schema_of::<FuturesCycleDto>()),
            ("BuildupPhaseDto", schema_of::<BuildupPhaseDto>()),
            (
                "FuturesCycleRegimeDto",
                schema_of::<FuturesCycleRegimeDto>(),
            ),
            (
                "FuturesHeatmapResponse",
                schema_of::<FuturesHeatmapResponse>(),
            ),
            (
                "FuturesHeatmapEntryDto",
                schema_of::<FuturesHeatmapEntryDto>(),
            ),
            (
                "SectorBuildupSummaryDto",
                schema_of::<SectorBuildupSummaryDto>(),
            ),
        ] {
            self.components.schemas.insert(name.to_string(), schema);
        }
        let get =
            |summary: &str, operation_id: &str, parameters: Vec<Parameter>, schema: Schema| {
                PathItem {
                    get: Some(Operation {
                        tags: vec!["market".to_string()],
                        summary: summary.to_string(),
                        operation_id: operation_id.to_string(),
                        parameters,
                        request_body: None,
                        responses: responses(
                            "Derivatives lab projection inside the v2 envelope",
                            schema,
                        ),
                        max_body_bytes: None,
                        transport: None,
                        deprecated: false,
                        security: bearer(),
                    }),
                    post: None,
                    put: None,
                    patch: None,
                    delete: None,
                }
            };
        let symbol = || Parameter {
            name: "symbol".to_string(),
            r#in: "query".to_string(),
            required: true,
            schema: schema_for!(String).schema.into(),
        };
        self.paths.insert(
            "/options/oi-timeseries".to_string(),
            get(
                "Intraday PE-CE OI, PCR, ATM straddle decay and Smart OI zones (expired-expiry replay)",
                "getOptionsOiTimeseries",
                vec![
                    symbol(),
                    query_param("expiry"),
                    query_param("as_of"),
                    query_param("limit"),
                ],
                oi_schema,
            ),
        );
        self.paths.insert(
            "/futures/buildup-cycle".to_string(),
            get(
                "Continuous futures 4-phase buildup, basis/carry and the LB-SB cycle regime",
                "getFuturesBuildupCycle",
                vec![
                    symbol(),
                    query_param("from"),
                    query_param("to"),
                    query_param("sessions"),
                ],
                fut_schema,
            ),
        );
        self.paths.insert(
            "/futures/heatmap".to_string(),
            get(
                "Universe-wide futures buildup heatmap and sector aggregation",
                "getFuturesHeatmap",
                vec![
                    query_param("as_of"),
                    query_param("sector"),
                    query_param("limit"),
                ],
                heatmap_schema,
            ),
        );
    }

    /// Registers typed `/screener/scans` and `/portfolios/{id}/rebalance` operations and the
    /// component schemas for their paged scan rows, backtest metrics (`total_fees`,
    /// `equity_curve`) and the rebalance preview.
    fn add_v2_screener_rebalance_paths(&mut self) {
        use tantra_runtime_api::ScreenerQuery;
        use tantra_runtime_api::rebalance::{
            PortfolioRebalanceRequest, PortfolioRebalanceResponse, RebalanceLegDto,
            RebalanceTargetDto,
        };
        use tantra_runtime_api::responses::{
            BacktestEquityPoint, BacktestMetrics, ScreenerResponse, ScreenerResultRow,
        };
        let json_content = |schema: Schema| {
            BTreeMap::from([("application/json".to_string(), MediaType { schema })])
        };
        let ok = |description: &str, schema: Schema| {
            BTreeMap::from([(
                "200".to_string(),
                Response {
                    description: description.to_string(),
                    content: json_content(schema),
                },
            )])
        };
        let scan_schema =
            register_schema::<ResponseEnvelope<ScreenerResponse>>(&mut self.components.schemas);
        let rebalance_schema = register_schema::<ResponseEnvelope<PortfolioRebalanceResponse>>(
            &mut self.components.schemas,
        );
        for (name, schema) in [
            ("ScreenerQuery", schema_of::<ScreenerQuery>()),
            ("ScreenerResponse", schema_of::<ScreenerResponse>()),
            ("ScreenerResultRow", schema_of::<ScreenerResultRow>()),
            ("BacktestMetrics", schema_of::<BacktestMetrics>()),
            ("BacktestEquityPoint", schema_of::<BacktestEquityPoint>()),
            (
                "PortfolioRebalanceRequest",
                schema_of::<PortfolioRebalanceRequest>(),
            ),
            (
                "PortfolioRebalanceResponse",
                schema_of::<PortfolioRebalanceResponse>(),
            ),
            ("RebalanceLegDto", schema_of::<RebalanceLegDto>()),
            ("RebalanceTargetDto", schema_of::<RebalanceTargetDto>()),
        ] {
            self.components.schemas.insert(name.to_string(), schema);
        }

        let mut scan = empty_path_item();
        scan.get = Some(Operation {
            tags: vec!["screener".to_string()],
            summary: "Scan a universe with structured filters; paged by limit and next_cursor"
                .to_string(),
            operation_id: "getScreenerScans".to_string(),
            parameters: ["filters", "universe", "tf", "as_of", "limit", "cursor"]
                .into_iter()
                .map(query_param)
                .collect(),
            request_body: None,
            responses: ok("Matching rows and the next page cursor", scan_schema),
            max_body_bytes: None,
            transport: None,
            deprecated: false,
            security: vec![],
        });
        self.paths.insert("/screener/scans".to_string(), scan);

        let mut rebalance = empty_path_item();
        rebalance.post = Some(Operation {
            tags: vec!["portfolios".to_string()],
            summary: "Read-only dry-run rebalance preview; places no orders and changes no state"
                .to_string(),
            operation_id: "postPortfoliosByIdRebalance".to_string(),
            parameters: vec![path_param("id")],
            request_body: Some(RequestBody {
                required: true,
                content: json_content(schema_of::<PortfolioRebalanceRequest>()),
            }),
            responses: ok(
                "Planned whole-share legs and post-trade targets",
                rebalance_schema,
            ),
            max_body_bytes: None,
            transport: None,
            deprecated: false,
            security: vec![],
        });
        self.paths
            .insert("/portfolios/{id}/rebalance".to_string(), rebalance);

        let fee_schema = register_schema::<
            ResponseEnvelope<tantra_runtime_api::fees::FeeEstimateResponse>,
        >(&mut self.components.schemas);
        for (name, schema) in [
            (
                "FeeEstimateRequestDto",
                schema_of::<tantra_runtime_api::fees::FeeEstimateRequestDto>(),
            ),
            (
                "FeeEstimateResponse",
                schema_of::<tantra_runtime_api::fees::FeeEstimateResponse>(),
            ),
            (
                "FeeBreakdownDto",
                schema_of::<tantra_runtime_api::fees::FeeBreakdownDto>(),
            ),
        ] {
            self.components.schemas.insert(name.to_string(), schema);
        }
        let mut fees = empty_path_item();
        fees.post = Some(Operation {
            tags: vec!["fees".to_string()],
            summary: "Estimate delivery-equity fees per leg".to_string(),
            operation_id: "postFeesEstimate".to_string(),
            parameters: vec![],
            request_body: Some(RequestBody {
                required: true,
                content: json_content(
                    schema_of::<tantra_runtime_api::fees::FeeEstimateRequestDto>(),
                ),
            }),
            responses: ok("Per-leg fee breakdowns", fee_schema),
            max_body_bytes: None,
            transport: None,
            deprecated: false,
            security: vec![],
        });
        self.paths.insert("/fees/estimate".to_string(), fees);

        let cg_schema = register_schema::<
            ResponseEnvelope<tantra_runtime_api::capital_gains::PortfolioCapitalGainsResponse>,
        >(&mut self.components.schemas);
        for (name, schema) in [
            (
                "PortfolioCapitalGainsResponse",
                schema_of::<tantra_runtime_api::capital_gains::PortfolioCapitalGainsResponse>(),
            ),
            (
                "FinancialYearGainsDto",
                schema_of::<tantra_runtime_api::capital_gains::FinancialYearGainsDto>(),
            ),
            (
                "RealizedLotDto",
                schema_of::<tantra_runtime_api::capital_gains::RealizedLotDto>(),
            ),
        ] {
            self.components.schemas.insert(name.to_string(), schema);
        }
        let mut gains = empty_path_item();
        gains.get = Some(Operation {
            tags: vec!["portfolio".to_string()],
            summary: "Realized FIFO capital gains of a stored portfolio for one financial year"
                .to_string(),
            operation_id: "getPortfoliosByIdCapitalGains".to_string(),
            parameters: vec![path_param("id"), query_param("fy")],
            request_body: None,
            responses: ok("Realized lots and financial-year totals", cg_schema),
            max_body_bytes: None,
            transport: None,
            deprecated: false,
            security: vec![],
        });
        self.paths
            .insert("/portfolios/{id}/capital-gains".to_string(), gains);
    }

    /// Registers typed `POST /trade-plan` operation and its request/response schemas.
    fn add_v2_trade_plan_path(&mut self) {
        use tantra_runtime_api::trade_plan::{TradePlanPreviewRequest, TradePlanPreviewResponse};
        let json_content = |schema: Schema| {
            BTreeMap::from([("application/json".to_string(), MediaType { schema })])
        };
        let plan_schema = register_schema::<ResponseEnvelope<TradePlanPreviewResponse>>(
            &mut self.components.schemas,
        );
        for (name, schema) in [
            (
                "TradePlanPreviewRequest",
                schema_of::<TradePlanPreviewRequest>(),
            ),
            (
                "TradePlanPreviewResponse",
                schema_of::<TradePlanPreviewResponse>(),
            ),
        ] {
            self.components.schemas.insert(name.to_string(), schema);
        }
        let mut item = empty_path_item();
        item.post = Some(Operation {
            tags: vec!["research".to_string()],
            summary: "Stateless trade-plan preview over recent daily bars; places no orders"
                .to_string(),
            operation_id: "postTradePlan".to_string(),
            parameters: vec![],
            request_body: Some(RequestBody {
                required: true,
                content: json_content(schema_of::<TradePlanPreviewRequest>()),
            }),
            responses: BTreeMap::from([(
                "200".to_string(),
                Response {
                    description:
                        "Quantized, risk-sized trade plan and optional detected chart pattern"
                            .to_string(),
                    content: json_content(plan_schema),
                },
            )]),
            max_body_bytes: None,
            transport: None,
            deprecated: false,
            security: vec![],
        });
        self.paths.insert("/trade-plan".to_string(), item);
    }

    /// Registers the v2-only `/universes` and `/universes/{id}` routes and component schemas.
    fn add_v2_universes_paths(&mut self) {
        use tantra_runtime_api::universes::{
            UniverseDetailResponse, UniverseMemberDto, UniverseSummaryDto, UniversesResponse,
        };
        let bearer = || {
            vec![SecurityRequirement {
                scheme: BTreeMap::from([("Bearer".to_string(), vec!["read".to_string()])]),
            }]
        };
        let json_content = |schema: Schema| {
            BTreeMap::from([("application/json".to_string(), MediaType { schema })])
        };
        let responses = |description: &str, schema: Schema| {
            BTreeMap::from([(
                "200".to_string(),
                Response {
                    description: description.to_string(),
                    content: json_content(schema),
                },
            )])
        };

        let list_schema =
            register_schema::<ResponseEnvelope<UniversesResponse>>(&mut self.components.schemas);
        let detail_schema = register_schema::<ResponseEnvelope<UniverseDetailResponse>>(
            &mut self.components.schemas,
        );
        for (name, schema) in [
            ("UniversesResponse", schema_of::<UniversesResponse>()),
            ("UniverseSummaryDto", schema_of::<UniverseSummaryDto>()),
            (
                "UniverseDetailResponse",
                schema_of::<UniverseDetailResponse>(),
            ),
            ("UniverseMemberDto", schema_of::<UniverseMemberDto>()),
        ] {
            self.components.schemas.insert(name.to_string(), schema);
        }

        self.paths.insert(
            "/universes".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["market-reference".to_string()],
                    summary: "List point-in-time index/constituent universes from the lakehouse"
                        .to_string(),
                    operation_id: "getUniverses".to_string(),
                    parameters: vec![
                        query_param("as_of"),
                        query_param("exchange"),
                        query_param("q"),
                    ],
                    request_body: None,
                    responses: responses(
                        "List of active index universes inside the v2 envelope",
                        list_schema,
                    ),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: bearer(),
                }),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );

        self.paths.insert(
            "/universes/{id}".to_string(),
            PathItem {
                get: Some(Operation {
                    tags: vec!["market-reference".to_string()],
                    summary: "Fetch point-in-time constituents for an index universe".to_string(),
                    operation_id: "getUniverseById".to_string(),
                    parameters: vec![path_param("id"), query_param("as_of")],
                    request_body: None,
                    responses: responses(
                        "Index universe constituents inside the v2 envelope",
                        detail_schema,
                    ),
                    max_body_bytes: None,
                    transport: None,
                    deprecated: false,
                    security: bearer(),
                }),
                post: None,
                put: None,
                patch: None,
                delete: None,
            },
        );
    }
}

/// Handler for `GET /api/v2/openapi.json`.
pub async fn get_openapi() -> axum::response::Response {
    let doc = OpenApiDocument::generate();
    (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        serde_json::to_string_pretty(&doc).unwrap_or_default(),
    )
        .into_response()
}

/// Handler for `GET /docs` and `GET /swagger-ui`.
pub async fn get_swagger_ui() -> axum::response::Html<&'static str> {
    axum::response::Html(SWAGGER_UI_HTML)
}

/// Swagger UI HTML page for the `/api/v2` document.
pub const SWAGGER_UI_HTML: &str = r#"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>Tantra REST API Documentation</title>
  <link rel="stylesheet" type="text/css" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css" />
  <style>
    body { margin: 0; background: #fafafa; font-family: sans-serif; }
    .topbar { display: block; }
  </style>
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-standalone-preset.js"></script>
  <script>
    window.onload = function() {
      window.ui = SwaggerUIBundle({
        url: "/api/v2/openapi.json",
        dom_id: '#swagger-ui',
        deepLinking: true,
        presets: [
          SwaggerUIBundle.presets.apis,
          SwaggerUIStandalonePreset
        ],
        layout: "StandaloneLayout"
      });
    };
  </script>
</body>
</html>"#;
