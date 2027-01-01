//! Wire types of the per-user profile (`/profile` routes).
//!
//! The server stores a profile as one JSON document per user; these are the shapes the
//! routes read and write. The store itself lives in `tantra-runtime-server`.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use schemars::r#gen::SchemaGenerator;
use schemars::schema::{Metadata, Schema, SchemaObject};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A source feeding a [`Module`], for example a broker adapter or a symbol list.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub struct Source {
    /// Source kind, for example `broker`, `symbols` or `parquet`.
    pub kind: String,
    /// Kind-specific reference (an adapter name, a list name, a directory).
    pub reference: String,
}

/// A named collection of sources.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub struct Module {
    /// Stable module id.
    pub id: String,
    /// Display name.
    pub name: String,
    /// The sources the module groups.
    pub sources: Vec<Source>,
    /// Whether the module is active.
    pub enabled: bool,
}

/// One named watchlist, keyed by its own stable id in `Profile.watchlists`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, JsonSchema)]
pub struct Watchlist {
    /// Display name of the watchlist (may differ from its map key / stable id).
    pub name: String,
    /// The instrument symbols the watchlist holds.
    pub instrument_ids: Vec<String>,
}

/// Wire shape for `Watchlist` that also accepts the legacy bare-array form.
#[derive(Deserialize)]
#[serde(untagged)]
enum WatchlistWire {
    /// Legacy bare symbol list: `["INFY"]` (pre-T7.4 stored profiles).
    Legacy(Vec<String>),
    /// New structured form: `{"name": ..., "instrument_ids": [...]}`.
    Structured {
        /// Display name of the watchlist.
        #[serde(default)]
        name: String,
        /// The instrument symbols the watchlist holds.
        #[serde(default)]
        instrument_ids: Vec<String>,
    },
}

impl<'de> Deserialize<'de> for Watchlist {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match WatchlistWire::deserialize(d)? {
            WatchlistWire::Structured {
                name,
                instrument_ids,
            } => Ok(Watchlist {
                name,
                instrument_ids,
            }),
            WatchlistWire::Legacy(symbols) => Ok(Watchlist {
                name: String::new(),
                instrument_ids: symbols,
            }),
        }
    }
}

/// Everything stored for one user (`GET` / `PUT /profile`).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct Profile {
    /// Monotonic revision, bumped by every successful write. A `PUT /profile` body carries the
    /// revision the client last read.
    pub revision: u64,
    /// Named workbench layouts (opaque to the server).
    #[schemars(with = "BTreeMap<String, FreeFormJson>")]
    pub layouts: BTreeMap<String, Value>,
    /// Modules by id.
    pub modules: BTreeMap<String, Module>,
    /// Named watchlists of symbols.
    pub watchlists: BTreeMap<String, Watchlist>,
    /// Shortlisted symbols.
    pub shortlist: Vec<String>,
    /// Preferences and theme (opaque to the server).
    #[schemars(with = "FreeFormJson")]
    pub preferences: Value,
    /// Workbench grid and the symbol in each pane (opaque to the server).
    #[schemars(with = "FreeFormJson")]
    pub workbench: Value,
    /// Alert rules (opaque to the server; may hold webhook URLs, visible only to this user).
    #[schemars(with = "FreeFormJson")]
    pub alerts: Value,
    /// Named portfolios (opaque to the server, like `preferences`).
    #[schemars(with = "FreeFormJson")]
    pub portfolios: Value,
    /// Named risk profiles (opaque to the server).
    #[schemars(with = "FreeFormJson")]
    pub risk_profiles: Value,
    /// Named workspaces (opaque to the server).
    #[schemars(with = "FreeFormJson")]
    pub workspaces: Value,
    /// Fields this server version does not know (written by a newer client or server); kept so
    /// a get / put round trip does not drop them.
    #[serde(flatten)]
    #[schemars(with = "BTreeMap<String, FreeFormJson>")]
    pub extra: BTreeMap<String, Value>,
}

/// Schema-only stand-in for a free-form client JSON blob (tantra-runtime gap 0079, plan 0020):
/// fields keep the type `serde_json::Value` and name this type through `schemars(with = ..)` so
/// the schema is a documented unconstrained value, not the shared `AnyValue`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FreeFormJson(pub Value);

impl JsonSchema for FreeFormJson {
    fn schema_name() -> String {
        "FreeFormJson".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        Schema::Object(SchemaObject {
            metadata: Some(Box::new(Metadata {
                title: Some(Self::schema_name()),
                description: Some(
                    "A free-form client JSON value, opaque to the server (preferences, layouts, workbench state).".into(),
                ),
                ..Metadata::default()
            })),
            ..SchemaObject::default()
        })
    }
}

/// The body of `PUT /profile/layouts/{name}`: a workbench layout, any JSON value (opaque to the
/// server). A named type so the OpenAPI spec and generated clients carry a request body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LayoutDocument(pub Value);

// By hand: schemars would name a bare `serde_json::Value` `AnyValue` and the registry would not
// know this type. An object schema with no constraints accepts any JSON value.
impl JsonSchema for LayoutDocument {
    fn schema_name() -> String {
        "LayoutDocument".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        Schema::Object(SchemaObject {
            metadata: Some(Box::new(Metadata {
                title: Some(Self::schema_name()),
                description: Some(
                    "A workbench layout: any JSON value, opaque to the server.".into(),
                ),
                ..Metadata::default()
            })),
            ..SchemaObject::default()
        })
    }
}

/// `GET /profile/layouts` response: the named layouts by name.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
pub struct LayoutsResponse {
    /// Layouts by name (opaque to the server).
    #[schemars(with = "BTreeMap<String, FreeFormJson>")]
    pub layouts: BTreeMap<String, Value>,
}

/// `GET /profile/modules` response: the modules by id.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
pub struct ModulesResponse {
    /// Modules by id.
    pub modules: BTreeMap<String, Module>,
}

/// Answer to a profile write that returns no profile: the revision now stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ProfileRevision {
    /// The profile's revision after the write.
    pub revision: u64,
}
