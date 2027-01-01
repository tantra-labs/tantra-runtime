//! Route registry builder (design 0006 R1a): every route is registered through [`RouteTable`],
//! and each builder call *requires* the route's auth scope, so a route cannot be added without
//! one. Registering a route records a [`RouteEntry`] (method, path, scope, body cap) next to the
//! axum route itself, which makes the registry the single source of truth for auth scope and
//! request-body cap: `scope_for` and the drift guards read the entries, and the body cap is
//! applied as a layer on the very route it is recorded for.
//!
//! GET and DELETE routes carry no body cap; POST, PUT and PATCH routes always do
//! ([`DEFAULT_BODY_BYTES`] unless the `*_capped` variant overrides it).

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::handler::Handler;
use axum::routing::{delete, get, patch, post, put};
use schemars::schema::Schema;

use crate::{AppState, RouteScope};

/// Request-body cap applied to every POST, PUT and PATCH route unless overridden.
pub(crate) const DEFAULT_BODY_BYTES: usize = 1024 * 1024;

/// Hook that registers a type's JSON Schema (and nested definitions) into `components.schemas`
/// and returns the root [`Schema`].
pub type SchemaRegisterFn = fn(&mut BTreeMap<String, Schema>) -> Schema;

/// Optional OpenAPI operation metadata attached directly to a [`RouteEntry`].
#[derive(Clone, Copy, Default)]
pub struct RouteMeta {
    /// Explicit OpenAPI `operationId` override.
    pub operation_id: Option<&'static str>,
    /// Short operation summary override.
    pub summary: Option<&'static str>,
    /// Single OpenAPI tag override.
    pub tag: Option<&'static str>,
    /// Typed JSON request-body schema hook.
    pub request_schema: Option<SchemaRegisterFn>,
    /// Typed JSON `200` response schema hook.
    pub response_schema: Option<SchemaRegisterFn>,
    /// Description paired with [`Self::response_schema`].
    pub response_description: Option<&'static str>,
    /// The handler has no body extractor: the operation declares no request body
    /// (tantra-runtime gap 0079, plan 0020).
    pub no_request_body: bool,
    /// Non-JSON transport (`"websocket"`, `"json-rpc"` or `"sse"`); the operation is marked with
    /// `x-tantra-transport` (tantra-runtime gap 0079, plan 0020).
    pub transport: Option<&'static str>,
    /// HTTP status the success schema is registered under instead of `"200"`.
    pub response_status: Option<&'static str>,
}

impl std::fmt::Debug for RouteMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteMeta")
            .field("operation_id", &self.operation_id)
            .field("summary", &self.summary)
            .field("tag", &self.tag)
            .field("request_schema", &self.request_schema.is_some())
            .field("response_schema", &self.response_schema.is_some())
            .field("response_description", &self.response_description)
            .field("no_request_body", &self.no_request_body)
            .field("transport", &self.transport)
            .field("response_status", &self.response_status)
            .finish()
    }
}

/// Converts the router's `:param` segment spelling to OpenAPI `{param}`.
pub fn brace_path(path: &str) -> String {
    path.split('/')
        .map(|seg| match seg.strip_prefix(':') {
            Some(name) => format!("{{{name}}}"),
            None => seg.to_string(),
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn register_schema_for<T: schemars::JsonSchema>(schemas: &mut BTreeMap<String, Schema>) -> Schema {
    let root = schemars::schema_for!(T);
    for (name, def) in root.definitions {
        schemas.entry(name).or_insert(def);
    }
    let schema: Schema = root.schema.into();
    if let Schema::Object(ref obj) = schema
        && let Some(ref meta) = obj.metadata
        && let Some(ref title) = meta.title
    {
        schemas
            .entry(title.clone())
            .or_insert_with(|| schema.clone());
    }
    schema
}

/// One registered route.
#[derive(Clone, Copy, Debug)]
pub struct RouteEntry {
    /// HTTP method, upper case.
    pub method: &'static str,
    /// Path with the router's own `:param` spelling, relative to `/api/v2` (or to the server
    /// root for a [`root`](Self::root) route).
    pub path: &'static str,
    /// The scope a caller needs (or `Public` / `Authenticated`).
    pub scope: RouteScope,
    /// Request-body cap in bytes; `Some` for POST, PUT and PATCH, `None` otherwise.
    pub body_limit: Option<usize>,
    /// Whether the route is mounted at the server root (documentation UI) rather than under
    /// `/api/v2`.
    pub root: bool,
    /// Optional OpenAPI metadata and typed schema hooks attached to this route.
    pub meta: RouteMeta,
}

/// A router under construction plus the entries registered on it.
pub(crate) struct RouteTable {
    router: Router<Arc<AppState>>,
    entries: Vec<RouteEntry>,
    root: bool,
}

macro_rules! bodyless {
    ($name:ident, $verb:literal, $func:ident) => {
        pub(crate) fn $name<H, T>(
            mut self,
            path: &'static str,
            handler: H,
            scope: RouteScope,
        ) -> Self
        where
            H: Handler<T, Arc<AppState>>,
            T: 'static,
        {
            self.router = self.router.route(path, $func(handler));
            self.record($verb, path, scope, None);
            self
        }
    };
}

macro_rules! with_body {
    ($name:ident, $capped:ident, $verb:literal, $func:ident) => {
        pub(crate) fn $name<H, T>(self, path: &'static str, handler: H, scope: RouteScope) -> Self
        where
            H: Handler<T, Arc<AppState>>,
            T: 'static,
        {
            self.$capped(path, handler, scope, DEFAULT_BODY_BYTES)
        }

        #[allow(dead_code)]
        pub(crate) fn $capped<H, T>(
            mut self,
            path: &'static str,
            handler: H,
            scope: RouteScope,
            cap: usize,
        ) -> Self
        where
            H: Handler<T, Arc<AppState>>,
            T: 'static,
        {
            self.router = self
                .router
                .route(path, $func(handler).layer(DefaultBodyLimit::max(cap)));
            self.record($verb, path, scope, Some(cap));
            self
        }
    };
}

impl RouteTable {
    pub(crate) fn new() -> Self {
        Self {
            router: Router::new(),
            entries: Vec::new(),
            root: false,
        }
    }

    /// A table whose routes are mounted at the server root instead of under `/api/v2`.
    pub(crate) fn new_root() -> Self {
        Self {
            root: true,
            ..Self::new()
        }
    }

    fn record(
        &mut self,
        method: &'static str,
        path: &'static str,
        scope: RouteScope,
        body_limit: Option<usize>,
    ) {
        self.entries.push(RouteEntry {
            method,
            path,
            scope,
            body_limit,
            root: self.root,
            meta: RouteMeta::default(),
        });
    }

    #[allow(dead_code)]
    pub(crate) fn with_op_id(mut self, id: &'static str) -> Self {
        if let Some(last) = self.entries.last_mut() {
            last.meta.operation_id = Some(id);
        }
        self
    }

    #[allow(dead_code)]
    pub(crate) fn with_summary(mut self, summary: &'static str) -> Self {
        if let Some(last) = self.entries.last_mut() {
            last.meta.summary = Some(summary);
        }
        self
    }

    #[allow(dead_code)]
    pub(crate) fn with_tag(mut self, tag: &'static str) -> Self {
        if let Some(last) = self.entries.last_mut() {
            last.meta.tag = Some(tag);
        }
        self
    }

    #[allow(dead_code)]
    pub(crate) fn with_request_schema<T: schemars::JsonSchema>(mut self) -> Self {
        if let Some(last) = self.entries.last_mut() {
            last.meta.request_schema = Some(register_schema_for::<T>);
        }
        self
    }

    #[allow(dead_code)]
    pub(crate) fn with_response_schema<T: schemars::JsonSchema>(
        mut self,
        description: &'static str,
    ) -> Self {
        if let Some(last) = self.entries.last_mut() {
            last.meta.response_schema = Some(register_schema_for::<T>);
            last.meta.response_description = Some(description);
        }
        self
    }

    /// Registers `ResponseEnvelope<T>` as the `200` schema: the body every `success(..)` handler
    /// actually sends (tantra-runtime gap 0079, plan 0020).
    pub(crate) fn with_enveloped_response<T: schemars::JsonSchema>(
        self,
        description: &'static str,
    ) -> Self {
        self.with_response_schema::<tantra_runtime_api::ResponseEnvelope<T>>(description)
    }

    /// Marks the route as having no request body (its handler reads none).
    /// tantra-runtime gap 0079, plan 0020.
    pub(crate) fn without_request_body(mut self) -> Self {
        if let Some(last) = self.entries.last_mut() {
            last.meta.no_request_body = true;
        }
        self
    }

    /// Marks the route as a non-JSON transport: `"websocket"`, `"json-rpc"` or `"sse"`.
    /// tantra-runtime gap 0079, plan 0020.
    pub(crate) fn raw_transport(mut self, kind: &'static str) -> Self {
        if let Some(last) = self.entries.last_mut() {
            last.meta.transport = Some(kind);
        }
        self
    }

    /// Like [`Self::with_enveloped_response`] but registered under `status` (e.g. `"201"`).
    /// tantra-runtime gap 0079, plan 0020.
    pub(crate) fn with_enveloped_response_status<T: schemars::JsonSchema>(
        mut self,
        status: &'static str,
        description: &'static str,
    ) -> Self {
        if let Some(last) = self.entries.last_mut() {
            last.meta.response_status = Some(status);
        }
        self.with_enveloped_response::<T>(description)
    }

    bodyless!(get, "GET", get);
    bodyless!(delete, "DELETE", delete);
    with_body!(post, post_capped, "POST", post);
    with_body!(put, put_capped, "PUT", put);
    with_body!(patch, patch_capped, "PATCH", patch);

    pub(crate) fn finish(self) -> (Router<Arc<AppState>>, Vec<RouteEntry>) {
        (self.router, self.entries)
    }
}
