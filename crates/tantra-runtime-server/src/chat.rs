//! Local-LLM-backed chat WebSocket bridge (`GET /ws/chat`).
//!
//! Bridges the `tantra-agent-chat` conversational engine (session/turn/event model) to this
//! server over a WebSocket, backed by `tantra-agent-llm`'s local Candle-GGUF provider (or an
//! OpenAI/Ollama-compatible fallback) and the read-only tool ports in
//! `tantra_runtime_engine::chat::chat_adapters`.
//!
//! `GET /ws/chat?workspace=<id>[&thread_id=<uuid>]` scopes the session to that workspace
//! ([`ChatQuery`]) — without `thread_id`, connecting again with the same `workspace` resumes its
//! most recent session (`SessionSelector::Continue`); with `thread_id`, the session store verifies
//! ownership against `(caller_id, workspace)` before resuming (`SessionSelector::Resume`), failing
//! closed if absent or owned by a different scope. Client -> server messages are `{"text": "..."}`;
//! everything the agent emits for the turn streams back as the chat engine's own `SessionEvent`
//! JSON, one WebSocket text frame per event.
//!
//! v1 scope (see `docs/gaps/0006-chat-agent-session-persistence-and-portfolio-tools.md`):
//! - Sessions persist to the configured database via
//!   [`tantra_runtime_persistence::SqlxSessionStore`] (embedded migrations run at boot) when a
//!   database is attached ([`AppState::with_database`]); without one they fall back to
//!   in-memory (`InMemorySessionStore`) and a server restart loses them.
//! - Portfolio-backed tools read through [`CallerPortfolioReader`] (docs/gaps/0040 item 3): each
//!   chat session sees only its caller's paper-ledger account (from the shared ledger, the real
//!   `POST /orders`/fill flow, via [`LedgerPortfolioReader`](tantra_runtime_engine::chat::chat_adapters::LedgerPortfolioReader)) plus that caller's stored
//!   portfolios. The WebSocket binds the session to its caller in [`SessionCallers`]; an
//!   unbound session (e.g. ACP, which runs turns without a session id) is refused.
//!
//! Market/screener tools read through live data via [`tantra_runtime_engine::chat::chat_market::FeedMarketReader`]/
//! [`tantra_runtime_engine::chat::chat_market::FeedSnapshotSource`]; items 1-5, 11-12 of
//! `docs/gaps/0007-chat-market-reader-approximations-and-missing-sources.md` are now closed
//! (projection bridges, indicators, display names, regime/risk metrics), leaving `market_depth`
//! as the remaining explicit gap (see that document). The price-alert tools write the caller's
//! `Profile.alerts` document through the profiles
//! store ([`tantra_runtime_engine::chat::chat_alerts::ProfileAlertStore`], agent plan 0006 Phase 2). The news/filings
//! content tools (agent plan 0006 Phase 3) read filings and news through the `tantra-data`
//! projections via [`tantra_runtime_engine::chat::chat_content::FeedContentReader`] (see
//! `tantra-data/docs/gaps/0006-news-ingestion.md`).

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::response::Response;
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use tracing::{debug, warn};

use tantra_agent_chat::{
    ChatAgent, ChatErrorView, CoordinationMode, InMemorySessionStore, SessionEvent,
    SessionSelector, ToolOutcome, ToolSet, TurnId, TurnOutcome,
};
use tantra_agent_core::{RuntimeMode, SessionId, SessionScope, SessionStore};
use tantra_agent_llm::{
    CatalogError, ConfigCatalog, ConfigError, LlmError, LlmProvider, MessagePart, ModelCatalog,
    Usage,
};
use tantra_runtime_api::{ErrorCode, ErrorDetail};

use crate::AppState;
use crate::ToolRuntime;
use crate::caller::Caller;
use crate::specialists::{SpecialistRegistry, apply_specialists, load_specialists_from_paths};
use tantra_runtime_engine::exec::chat_portfolio::SessionCallers;

/// The set of LLM providers a chat session can route a turn to: the server default plus any
/// per-turn `model` overrides registered at startup (gap 0009 — T17.2).
///
/// A per-turn override that matches no registered provider — and no GGUF file / remote base
/// URL that could serve it — resolves to an explicit [`LlmError::Capability`] notice; the
/// caller surfaces that notice in the chat reply instead of silently falling back.
#[derive(Clone)]
pub struct LlmProviderRegistry {
    /// The server-default provider (used whenever no `model` override is sent, and for
    /// `model` overrides equal to the default model name).
    default: Arc<dyn LlmProvider>,
    /// Extra providers keyed by exact model name, resolvable per turn.
    overrides: HashMap<String, Arc<dyn LlmProvider>>,
    /// Sorted configured model ids (for error messages and listings).
    ids: Vec<String>,
}

impl LlmProviderRegistry {
    /// Builds the registry from a [`ModelCatalog`] (loaded from `tantra.jsonc`): the default is
    /// the catalog default; every catalog id (`provider/model`) is registered, plus the upstream
    /// `model_name()` as an alias when it does not collide with another key.
    pub fn from_catalog(catalog: &dyn ModelCatalog) -> Result<Self, CatalogError> {
        let default = catalog.provider(&catalog.default_model())?;
        let mut overrides: HashMap<String, Arc<dyn LlmProvider>> = HashMap::new();
        let mut ids: Vec<String> = Vec::new();
        let mut aliases: Vec<(String, Arc<dyn LlmProvider>)> = Vec::new();
        for info in catalog.models() {
            let provider = catalog.provider(&info.id)?;
            aliases.push((provider.model_name().to_string(), provider.clone()));
            ids.push(info.id.clone());
            overrides.insert(info.id, provider);
        }
        for (alias, provider) in aliases {
            overrides.entry(alias).or_insert(provider);
        }
        ids.sort();
        Ok(Self {
            default,
            overrides,
            ids,
        })
    }

    /// The configured model ids, sorted.
    pub fn models(&self) -> Vec<String> {
        self.ids.clone()
    }

    /// Builds a registry from explicit providers (tests and embedders inject fakes here;
    /// the production path is [`LlmProviderRegistry::from_catalog`]).
    pub fn new(
        default: Arc<dyn LlmProvider>,
        overrides: HashMap<String, Arc<dyn LlmProvider>>,
    ) -> Self {
        let mut ids: Vec<String> = overrides.keys().cloned().collect();
        ids.sort();
        Self {
            default,
            overrides,
            ids,
        }
    }

    /// The server-default provider.
    pub fn default(&self) -> Arc<dyn LlmProvider> {
        self.default.clone()
    }

    /// The server-default model name.
    pub fn default_model(&self) -> &str {
        self.default.model_name()
    }

    /// Resolves the provider for a per-turn `model` override.
    ///
    /// - `None`/blank or equal to the default model name → the default provider (the
    ///   server-default path stays byte-identical).
    /// - a registered override → that provider;
    /// - otherwise → [`LlmError::Capability`] naming the requested model (never a silent
    ///   fallback to another model).
    pub fn resolve(&self, model: Option<&str>) -> Result<Arc<dyn LlmProvider>, LlmError> {
        match model.map(str::trim).filter(|s| !s.is_empty()) {
            None => Ok(self.default.clone()),
            Some(m) if m.eq_ignore_ascii_case(self.default.model_name()) => {
                Ok(self.default.clone())
            }
            Some(m) => {
                if let Some(provider) = self.overrides.get(m) {
                    return Ok(provider.clone());
                }
                if let Some((_, provider)) = self
                    .overrides
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(m))
                {
                    return Ok(provider.clone());
                }
                Err(LlmError::Capability(format!(
                    "model '{m}' is not configured — available: {}; add it to tantra.jsonc \
                     (see tantra-agent/docs/design/provider-config.md)",
                    self.ids.join(", ")
                )))
            }
        }
    }
}

/// Builds the runtime [`tantra_runtime_engine::jobs::JobRegistry`] for the chat trade-intent sink
/// (docs/gaps/0007 item 17, gap 0032): uses [`tantra_runtime_engine::jobs::SqlxJobRegistry`]
/// when a database is configured (multi-process safe), otherwise wraps the file registry
/// (the configured `TANTRA_JOBS_PATH` or `~/.tantra/jobs.json`) in [`tantra_runtime_engine::jobs::AsyncFileJobRegistry`]
/// so file I/O stays off Tokio worker threads.
pub(crate) fn jobs_registry(
    database: Option<&tantra_runtime_persistence::Database>,
    jobs_path: Option<std::path::PathBuf>,
) -> Option<Arc<dyn tantra_runtime_engine::jobs::JobRegistry>> {
    if let Some(db) = database {
        return Some(Arc::new(tantra_runtime_engine::jobs::SqlxJobRegistry::new(
            db,
        )));
    }
    let path = jobs_path.or_else(|| {
        std::env::var("HOME").ok().map(|home| {
            std::path::PathBuf::from(home)
                .join(".tantra")
                .join("jobs.json")
        })
    })?;
    match tantra_runtime_engine::jobs::FileJobRegistry::load_or_create(path) {
        Ok(registry) => Some(Arc::new(
            tantra_runtime_engine::jobs::AsyncFileJobRegistry::from_shared(Arc::new(
                std::sync::Mutex::new(registry),
            )),
        )),
        Err(e) => {
            tracing::warn!("jobs registry not available for the chat trade-intent sink: {e}");
            None
        }
    }
}

/// The chat-agent runtime held by [`AppState`] once configured: the built conversational agent,
/// ready to open one fresh session per WebSocket connection, plus the per-turn `model`
/// override registry (gap 0009 — T17.2) and backing [`SessionStore`].
pub struct ChatRuntime {
    agent: Arc<ChatAgent>,
    providers: LlmProviderRegistry,
    /// Shared session persistence port used by both `/ws/chat` and `/api/v2/chat/threads`.
    session_store: Arc<dyn SessionStore>,
    /// ACP (`GET /api/v2/acp`) agent host shared by all ACP connections (agent plan 0019 Phase 2).
    acp: Arc<AcpBridge>,
    /// The LLM-independent tool composition (also served on `/api/v2/mcp`, gap 0045 item 1).
    tools: Arc<ToolRuntime>,
    /// Loaded specialist specifications and per-model coordination modes (`tantra-agent` gap 0025).
    specialists: SpecialistRegistry,
}

/// Maximum concurrent ACP WebSocket connections.
const ACP_MAX_CONNECTIONS: usize = 64;

/// System prompt base for the ACP agent host.
pub const ACP_SYSTEM_PROMPT_BASE: &str = "You are Tantra, an intelligent quantitative finance and algorithmic trading assistant for Indian equities (NSE/BSE). Use the tools to fetch real data; never invent prices or statistics.";

/// The ACP agent host plus a connection-cap semaphore.
pub(crate) struct AcpBridge {
    host: Arc<tantra_agent_acp::AgentHost>,
    slots: Arc<tokio::sync::Semaphore>,
}

impl AcpBridge {
    fn new_with_prompt(
        system_prompt: String,
        tools: Arc<tantra_agent_chat::ToolSet>,
        store: Arc<dyn SessionStore>,
        catalog: Arc<dyn tantra_agent_acp::ModelCatalog>,
    ) -> Self {
        let host = tantra_agent_acp::AgentHost {
            system_prompt,
            tools,
            store,
            catalog,
            turn_config: tantra_agent_chat::TurnConfig::default(),
            max_sessions: 8,
        };
        Self {
            host: Arc::new(host),
            slots: Arc::new(tokio::sync::Semaphore::new(ACP_MAX_CONNECTIONS)),
        }
    }
}

impl ChatRuntime {
    /// Binds the served state for in-process strategy-loop tools (first bind wins).
    pub(crate) fn bind_state(&self, state: &Arc<AppState>) {
        self.tools.bind_state(state);
    }

    /// The shared [`ToolRuntime`] this chat agent was built from.
    pub fn tools(&self) -> Arc<ToolRuntime> {
        Arc::clone(&self.tools)
    }

    /// Resolves the provider for a per-turn `model` override (see [`LlmProviderRegistry::resolve`]):
    /// the server default when no override is sent, the matching registered provider when one
    /// differs from the default, and an explicit [`LlmError::Capability`] notice when the
    /// requested model is not available locally (no GGUF file / remote base URL for it).
    pub fn provider_for(&self, model: Option<&str>) -> Result<Arc<dyn LlmProvider>, LlmError> {
        self.providers.resolve(model)
    }

    /// The server-default model name, as reported in the `SessionOpened` event.
    pub fn default_model(&self) -> &str {
        self.providers.default_model()
    }

    /// Returns the shared [`SessionStore`] backing chat sessions and threads.
    pub fn session_store(&self) -> Arc<dyn SessionStore> {
        Arc::clone(&self.session_store)
    }

    /// Returns the loaded [`SpecialistRegistry`] (`tantra-agent` gap 0025).
    pub fn specialists(&self) -> &SpecialistRegistry {
        &self.specialists
    }

    /// Resolves the per-model [`CoordinationMode`], effective system prompt, and [`ToolSet`]
    /// for `model` against this runtime's [`SpecialistRegistry`] (`tantra-agent` gap 0025).
    pub fn resolve_model_coordination(
        &self,
        model: &str,
        base_prompt: &str,
    ) -> Result<(CoordinationMode, String, ToolSet), LlmError> {
        let provider = self.provider_for(Some(model))?;
        let mut registry = self.tools.registry.clone();
        Ok(apply_specialists(
            &mut registry,
            &self.specialists,
            model,
            provider,
            Arc::clone(&self.session_store),
            base_prompt,
        ))
    }

    /// Builds a [`ChatRuntime`] from an explicit provider registry with a presentation-only tool
    /// runtime and an in-memory session store. This is the injection point for tests and
    /// lightweight embedders; production uses [`ChatRuntime::from_config_with_tools`].
    pub fn with_provider_registry(providers: LlmProviderRegistry) -> anyhow::Result<Self> {
        let session_store: Arc<dyn SessionStore> = Arc::new(InMemorySessionStore::new());
        Self::with_provider_registry_and_store(providers, session_store)
    }

    /// Builds a [`ChatRuntime`] from an explicit provider registry and an explicit [`SessionStore`]
    /// (for tests verifying SQLx or shared thread CRUD persistence across connections).
    pub fn with_provider_registry_and_store(
        providers: LlmProviderRegistry,
        session_store: Arc<dyn SessionStore>,
    ) -> anyhow::Result<Self> {
        Self::from_parts_with_specialists(
            Arc::new(ToolRuntime::presentation_only()),
            providers,
            session_store,
            SpecialistRegistry::default(),
        )
    }

    /// Builds a [`ChatRuntime`] over explicit `tools`, `providers`, `session_store`, and
    /// `specialists` without requiring real network LLM providers (`tantra-agent` gap 0025).
    pub fn from_parts_with_specialists(
        tools: Arc<ToolRuntime>,
        providers: LlmProviderRegistry,
        session_store: Arc<dyn SessionStore>,
        specialists: SpecialistRegistry,
    ) -> anyhow::Result<Self> {
        let mut static_catalog = tantra_agent_acp::StaticCatalog::new().with_model(
            "default",
            "Default",
            providers.default(),
        );
        for model_id in providers.models() {
            if let Ok(provider) = providers.resolve(Some(&model_id)) {
                static_catalog = static_catalog.with_model(model_id.clone(), model_id, provider);
            }
        }
        let catalog: Arc<dyn tantra_agent_acp::ModelCatalog> = Arc::new(static_catalog);
        let default_model = providers.default_model().to_string();
        Self::assemble_with_specialists(
            tools,
            providers,
            catalog,
            session_store,
            &default_model,
            specialists,
        )
    }

    /// Wires the chat agent and ACP host over an already-built [`ToolRuntime`] and
    /// [`SpecialistRegistry`].
    fn assemble_with_specialists(
        tools: Arc<ToolRuntime>,
        providers: LlmProviderRegistry,
        catalog: Arc<dyn tantra_agent_acp::ModelCatalog>,
        session_store: Arc<dyn SessionStore>,
        default_model_id: &str,
        specialists: SpecialistRegistry,
    ) -> anyhow::Result<Self> {
        let mut chat_registry = tools.registry.clone();
        let acp_base_prompt = format!(
            "{ACP_SYSTEM_PROMPT_BASE}\n\n{}",
            tantra_agent_chat_tools::PRESENT_VIEW_GUIDANCE
        );
        let (_mode, acp_prompt, effective_toolset) = apply_specialists(
            &mut chat_registry,
            &specialists,
            default_model_id,
            providers.default(),
            Arc::clone(&session_store),
            &acp_base_prompt,
        );
        let acp = Arc::new(AcpBridge::new_with_prompt(
            acp_prompt,
            Arc::new(effective_toolset),
            Arc::clone(&session_store),
            catalog,
        ));
        let agent = ChatAgent::builder(
            providers.default(),
            chat_registry,
            Arc::clone(&session_store),
        )
        .build()?;
        Ok(Self {
            agent: Arc::new(agent),
            providers,
            session_store,
            acp,
            tools,
            specialists,
        })
    }

    /// The live session-to-caller registry used to scope the portfolio tools.
    pub fn session_callers(&self) -> Arc<SessionCallers> {
        self.tools.session_callers()
    }

    /// Builds a [`ChatRuntime`] over `tools` if an LLM provider config (`tantra.jsonc`) exists;
    /// returns `Ok(None)` when none is found, so the caller leaves `AppState::chat` as `None`
    /// instead of failing server boot (the tool runtime and `/api/v2/mcp` still work).
    /// `database`, when set, persists sessions via
    /// [`tantra_runtime_persistence::SqlxSessionStore`] (docs/gaps/0006); otherwise in-memory.
    pub fn from_config_with_tools(
        tools: Arc<ToolRuntime>,
        database: Option<Arc<tantra_runtime_persistence::Database>>,
    ) -> anyhow::Result<Option<Self>> {
        let loaded = match tantra_agent_llm::load_config(None) {
            Ok(l) => l,
            Err(ConfigError::NotFound { searched }) => {
                tracing::info!(
                    "chat disabled: no tantra.jsonc provider config found (searched {searched:?})"
                );
                return Ok(None);
            }
            Err(e) => return Err(anyhow::anyhow!("invalid LLM provider config: {e}")),
        };
        let catalog = ConfigCatalog::build(&loaded, &|k| std::env::var(k).ok())
            .map_err(|e| anyhow::anyhow!("invalid LLM provider config: {e}"))?;
        let providers = LlmProviderRegistry::from_catalog(&catalog)
            .map_err(|e| anyhow::anyhow!("invalid LLM provider config: {e}"))?;
        let specialists = load_specialists_from_paths(&loaded.sources)
            .map_err(|e| anyhow::anyhow!("invalid specialist config: {e}"))?;
        let default_model_id = catalog.default_model();
        tracing::info!(
            default = %default_model_id,
            models = catalog.models().len(),
            specialists = specialists.specs.len(),
            "chat LLM providers loaded from {:?}",
            loaded.sources
        );
        let session_store: Arc<dyn SessionStore> = match database {
            Some(db) => Arc::new(tantra_runtime_persistence::SqlxSessionStore::new(
                db.as_ref(),
            )),
            None => Arc::new(InMemorySessionStore::new()),
        };
        Self::assemble_with_specialists(
            tools,
            providers,
            Arc::new(catalog),
            session_store,
            &default_model_id,
            specialists,
        )
        .map(Some)
    }
}

/// Incoming client message shape: `{"text": "...", "model": "…", "attachments": [...]}`.
///
/// `text` is required; `model` (per-turn override) and `attachments` (multimodal image
/// parts) are optional and default to unset, so the legacy `{ "text": ... }` payloads the
/// v1 web client sends keep parsing unchanged (gap 0009).
#[derive(Debug, Clone, Deserialize)]
pub struct ChatClientMessage {
    /// User text prompt.
    pub text: String,
    /// Optional per-turn model override. When it differs from the server default the runtime
    /// routes the turn through the matching [`LlmProviderRegistry`] entry (or an explicit
    /// capability notice is returned when the model is not available locally).
    #[serde(default)]
    pub model: Option<String>,
    /// Optional base64 image attachments (`image/png` / `image/jpeg`) for vision-capable
    /// providers (e.g. `Capture area for Quant` chart snapshots).
    #[serde(default)]
    pub attachments: Option<Vec<ChatAttachmentInput>>,
}

/// A base64-encoded image attachment submitted on a chat turn.
///
/// `data` carries the raw base64 payload unmodified (the pipeline never decodes or re-encodes
/// it); only the MIME type is validated (`image/png` / `image/jpeg`).
#[derive(Debug, Clone, Deserialize)]
pub struct ChatAttachmentInput {
    /// Image MIME type (`image/png`, `image/jpeg`).
    pub mime_type: String,
    /// Base64-encoded image bytes.
    pub data: String,
}

/// Query params accepted on `GET /ws/chat`.
#[derive(Debug, Clone, Deserialize)]
pub struct ChatQuery {
    /// Workspace identifier the session is scoped to. Each distinct workspace gets its own
    /// session (and, once `SqlxSessionStore` lands per `docs/gaps/0006`, its own persisted
    /// history) — connections with the same `workspace` resume the most recent session for it
    /// rather than starting a new one (`SessionSelector::Continue`, not `New`).
    /// Omitted/blank falls back to a fixed `"default"` scope, matching pre-workspace-scoping
    /// behavior for any caller that doesn't pass one yet.
    workspace: Option<String>,
    /// Explicit thread/session UUID to resume. When provided and non-blank, the server verifies
    /// ownership against the resolved `(caller_id, workspace)` scope and fails closed if absent,
    /// malformed, or owned by another caller/workspace.
    #[serde(default)]
    thread_id: Option<String>,
}

/// The chat session scope for `caller_id` and an optional `workspace`: the workspace (trimmed,
/// blank means `"default"`) namespaced by the caller so two callers never share a session. The
/// auth-off default user keeps the bare workspace so existing sessions still resume.
#[doc(hidden)]
pub fn chat_scope_name(caller_id: &str, workspace: Option<&str>) -> String {
    let workspace = workspace
        .map(str::trim)
        .filter(|w| !w.is_empty())
        .unwrap_or("default");
    if caller_id == tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID {
        workspace.to_owned()
    } else {
        format!("{caller_id}/{workspace}")
    }
}

/// Refuses a caller id or workspace containing `/`: [`chat_scope_name`] joins them with `/`, so
/// either would let one caller's scope name alias another's (gap 0043 item 9).
#[doc(hidden)]
pub fn chat_scope_error(caller_id: &str, workspace: Option<&str>) -> Option<ErrorDetail> {
    let bad = |what: &str, reason: &str| {
        Some(
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("{what} must not contain '/'"),
            )
            .with_context(serde_json::json!({"reason": reason})),
        )
    };
    if workspace.is_some_and(|w| w.contains('/')) {
        return bad("workspace", "invalid_workspace");
    }
    if caller_id.contains('/') {
        return bad("caller id", "invalid_caller");
    }
    None
}

/// Upgrades an HTTP connection to a WebSocket bound to one chat-agent session, scoped to the
/// requested `(caller_id, workspace)` and optional `thread_id`.
pub async fn chat_ws_handler(
    Caller(caller_id): Caller,
    ws: WebSocketUpgrade,
    State(app_state): State<Arc<AppState>>,
    Query(query): Query<ChatQuery>,
) -> Response {
    // A '/' in the workspace would make `chat_scope_name` ambiguous (the default user's
    // workspace `alice/x` equals caller `alice`'s workspace `x`), so it is refused.
    if let Some(detail) = chat_scope_error(&caller_id, query.workspace.as_deref()) {
        return crate::market::error(detail);
    }
    let scope_name = chat_scope_name(&caller_id, query.workspace.as_deref());
    let thread_id = query
        .thread_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    ws.on_upgrade(move |socket| {
        handle_chat_socket(socket, app_state, scope_name, thread_id, caller_id)
    })
}

/// Handles one chat WebSocket connection: client text frames are submitted as turns, and every
/// session event the agent emits streams back as a JSON text frame.
async fn handle_chat_socket(
    socket: WebSocket,
    state: Arc<AppState>,
    scope_name: String,
    thread_id: Option<String>,
    caller_id: String,
) {
    let (mut sender, mut receiver) = socket.split();

    let Some(chat) = state.chat.clone() else {
        let err = serde_json::json!({
            "type": "error",
            "message": "chat not configured — add an LLM provider to tantra.jsonc (see tantra-agent/docs/design/provider-config.md)",
        });
        let _ = sender.send(Message::Text(err.to_string())).await;
        return;
    };

    let selector = match thread_id {
        Some(raw_id) => {
            let Ok(id) = raw_id.parse::<SessionId>() else {
                let err = serde_json::json!({
                    "type": "error",
                    "message": format!("invalid thread_id '{raw_id}': expected UUID"),
                });
                let _ = sender.send(Message::Text(err.to_string())).await;
                return;
            };
            match chat.session_store().get(id).await {
                Ok(Some(info)) if info.profile == scope_name => SessionSelector::Resume(id),
                Ok(_) => {
                    let err = serde_json::json!({
                        "type": "error",
                        "message": format!("thread '{id}' not found in workspace scope"),
                    });
                    let _ = sender.send(Message::Text(err.to_string())).await;
                    return;
                }
                Err(e) => {
                    let err = serde_json::json!({
                        "type": "error",
                        "message": format!("failed to verify thread '{id}': {e}"),
                    });
                    let _ = sender.send(Message::Text(err.to_string())).await;
                    return;
                }
            }
        }
        None => SessionSelector::Continue(SessionScope::new(&scope_name, RuntimeMode::Live)),
    };

    let (handle, mut events) = match chat.agent.open(selector).await {
        Ok(pair) => pair,
        Err(e) => {
            warn!("chat session open failed: {e}");
            let err = serde_json::json!({"type": "error", "message": e.to_string()});
            let _ = sender.send(Message::Text(err.to_string())).await;
            return;
        }
    };

    // Bind the session to this socket's caller so the portfolio tools serve only their data
    // (docs/gaps/0040 item 3). A session already bound to another caller is refused outright:
    // leaving the socket open would let its tool calls resolve to the other caller.
    let bound = match handle.session_id() {
        Some(id) => {
            if chat.tools.session_callers.register(id, &caller_id).await {
                Some(chat.tools.session_callers.guard(id))
            } else if chat
                .tools
                .session_callers
                .caller_of(id)
                .await
                .is_some_and(|owner| owner != caller_id)
            {
                warn!(session = ?id, "chat session is bound to another caller; closing socket");
                let err = serde_json::json!({
                    "type": "error",
                    "message": "chat session is in use by another caller",
                });
                let _ = sender.send(Message::Text(err.to_string())).await;
                return;
            } else {
                warn!(session = ?id, "session registry full; portfolio tools will refuse");
                None
            }
        }
        None => None,
    };

    loop {
        tokio::select! {
            biased;

            client_msg = receiver.next() => {
                let Some(msg) = client_msg else {
                    debug!("chat WebSocket client disconnected");
                    break;
                };
                match msg {
                    Ok(Message::Text(text)) => {
                        match serde_json::from_str::<ChatClientMessage>(&text) {
                            Ok(ChatClientMessage {
                                text,
                                model,
                                attachments,
                            }) => {
                                // Validate attachment MIME types up front: only base64
                                // `image/png` / `image/jpeg` are accepted (gap 0009 — T17.2).
                                let mut attachment_parts: Vec<MessagePart> = Vec::new();
                                let mut unsupported_mimes: Vec<String> = Vec::new();
                                for attachment in attachments.unwrap_or_default() {
                                    match attachment.mime_type.as_str() {
                                        "image/png" | "image/jpeg" => {
                                            attachment_parts.push(MessagePart::Image {
                                                mime_type: attachment.mime_type,
                                                data: attachment.data,
                                            });
                                        }
                                        other => unsupported_mimes.push(other.to_string()),
                                    }
                                }
                                if !unsupported_mimes.is_empty() {
                                    send_capability_notice(
                                        &mut sender,
                                        &format!(
                                            "unsupported attachment MIME type(s): {} (supported: image/png, image/jpeg)",
                                            unsupported_mimes.join(", ")
                                        ),
                                    )
                                    .await;
                                    continue;
                                }

                                // Per-turn model override routing: the default provider when no
                                // override is sent, the matching provider when one differs from
                                // the default, or an explicit capability notice when the
                                // requested model is not available locally.
                                let provider = match chat.provider_for(model.as_deref()) {
                                    Ok(provider) => provider,
                                    Err(e) => {
                                        send_capability_notice(&mut sender, &e.to_string()).await;
                                        continue;
                                    }
                                };

                                // Tell the client when a per-turn override actually switched
                                // models (the session otherwise reports the server default).
                                if model.is_some() && provider.model_name() != chat.default_model()
                                {
                                    let event = SessionEvent::ProviderChanged {
                                        provider: None,
                                        model: Some(provider.model_name().to_string()),
                                    };
                                    match serde_json::to_string(&event) {
                                        Ok(json) => {
                                            if sender.send(Message::Text(json)).await.is_err() {
                                                break;
                                            }
                                        }
                                        Err(e) => {
                                            warn!("failed to serialize chat session event: {e}")
                                        }
                                    }
                                }

                                if let Err(e) = handle
                                    .submit_turn(text, attachment_parts, Some(provider))
                                    .await
                                {
                                    warn!("chat submit failed: {e}");
                                }
                            }
                            Err(e) => debug!("ignoring malformed chat client message: {e}"),
                        }
                    }
                    Ok(Message::Close(_)) | Err(_) => {
                        debug!("chat WebSocket connection closed");
                        break;
                    }
                    _ => {}
                }
            }

            event = events.next() => {
                let Some(event) = event else {
                    debug!("chat session event stream closed");
                    break;
                };
                publish_tool_progress(&state, &caller_id, handle.session_id(), &event);
                match serde_json::to_string(&event) {
                    Ok(json) => {
                        if sender.send(Message::Text(json)).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => warn!("failed to serialize chat session event: {e}"),
                }
            }
        }
    }

    // Dropping the guard releases the binding (also when this future is cancelled).
    drop(bound);
}

/// Forwards a chat tool's `ToolProgress` and `ToolFinished` lifecycle events to the caller's
/// `/api/v2/stream` `research` channel (tantra-runtime gap 0047).
pub fn publish_tool_progress(
    state: &AppState,
    caller_id: &str,
    session: Option<SessionId>,
    event: &SessionEvent,
) {
    let (step, status, message, fraction) = match event {
        SessionEvent::ToolProgress {
            call_id,
            message,
            fraction,
            ..
        } => (
            call_id.to_string(),
            crate::dossiers::ResearchStepStatus::Running,
            message.clone(),
            *fraction,
        ),
        SessionEvent::ToolFinished {
            call_id,
            name,
            outcome,
            ..
        } => match outcome {
            ToolOutcome::Success => (
                call_id.to_string(),
                crate::dossiers::ResearchStepStatus::Completed,
                format!("{name} completed"),
                Some(tantra_core::rust_decimal::Decimal::ONE),
            ),
            ToolOutcome::Error(err) | ToolOutcome::Denied(err) => (
                call_id.to_string(),
                crate::dossiers::ResearchStepStatus::Failed,
                err.clone(),
                None,
            ),
        },
        _ => return,
    };
    let Some(session) = session else { return };
    // No subscribers is fine.
    let _ = state
        .research_progress
        .send(crate::dossiers::ResearchStepProgress {
            owner: caller_id.to_owned(),
            session_id: session.to_string(),
            step,
            status,
            message,
            fraction,
        });
}

/// Streams an explicit, honest capability notice to the client as a short assistant-style
/// turn (`TurnStarted` / `TextDelta` / `TurnEnded`), so a missing capability — an unavailable
/// per-turn model override, an unsupported attachment MIME type, a text-only model receiving
/// an image — is visible in the chat transcript instead of being silently dropped or falling
/// back to another model. The notice turn uses [`TurnId`] `0` (the session actor numbers its
/// own turns from 1); no provider is invoked and nothing is persisted.
async fn send_capability_notice(
    sender: &mut futures::stream::SplitSink<WebSocket, Message>,
    notice: &str,
) {
    let turn = TurnId(0);
    let events = [
        SessionEvent::TurnStarted {
            turn,
            queued_behind: 0,
        },
        SessionEvent::TextDelta {
            turn,
            round: 1,
            text: notice.to_string(),
        },
        SessionEvent::TurnEnded {
            turn,
            outcome: TurnOutcome::Failed {
                error: ChatErrorView {
                    kind: "capability".into(),
                    message: notice.to_string(),
                },
            },
            usage: Usage::default(),
            rounds: 1,
            persisted: false,
        },
    ];
    for event in events {
        match serde_json::to_string(&event) {
            Ok(json) => {
                if sender.send(Message::Text(json)).await.is_err() {
                    return;
                }
            }
            Err(e) => warn!("failed to serialize chat session event: {e}"),
        }
    }
}

/// Query params accepted on `GET /api/v2/acp`.
#[derive(Debug, Clone, Deserialize)]
pub struct AcpQuery {
    /// Workspace the connection's sessions are scoped to (same rules as [`ChatQuery`]).
    #[serde(default)]
    pub workspace: Option<String>,
}

/// Binds each ACP session to the authenticated caller in the shared [`SessionCallers`] registry.
struct CallerAcpBinder {
    callers: Arc<SessionCallers>,
    caller: String,
    scope: SessionScope,
    /// Bindings this connection holds and has not released, counted like the `SessionCallers`
    /// refcount; `release_all` frees them even when `serve` is aborted or panics before its own
    /// release pass.
    bound: tokio::sync::Mutex<HashMap<SessionId, usize>>,
}

impl CallerAcpBinder {
    /// Releases every binding this connection still holds.
    async fn release_all(&self) {
        let held: Vec<(SessionId, usize)> = self.bound.lock().await.drain().collect();
        for (id, count) in held {
            for _ in 0..count {
                self.callers.unregister(id).await;
            }
        }
    }
}

#[async_trait::async_trait]
impl tantra_agent_acp::SessionBinder for CallerAcpBinder {
    fn scope(&self) -> SessionScope {
        self.scope.clone()
    }
    async fn bind(&self, session: SessionId) -> bool {
        let ok = self.callers.register(session, &self.caller).await;
        if ok {
            *self.bound.lock().await.entry(session).or_insert(0) += 1;
        }
        ok
    }
    async fn release(&self, session: SessionId) {
        // Only a binding this connection still holds is unregistered.
        let held = {
            let mut bound = self.bound.lock().await;
            match bound.get_mut(&session) {
                Some(count) => {
                    *count -= 1;
                    if *count == 0 {
                        bound.remove(&session);
                    }
                    true
                }
                None => false,
            }
        };
        if held {
            self.callers.unregister(session).await;
        }
    }
}

/// `GET /api/v2/acp` — serves the Tantra chat agent over the Agent Client Protocol (newline-delimited
/// JSON-RPC, one message per WebSocket text frame) with the runtime's full chat tool set.
///
/// Extracting [`Caller`] makes the route fail closed when auth is enforced.
pub async fn acp_ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Query(query): Query<AcpQuery>,
) -> Response {
    // Same ambiguity guard as `chat_ws_handler`: `chat_scope_name` joins with '/'.
    if let Some(detail) = chat_scope_error(&caller.0, query.workspace.as_deref()) {
        return crate::market::error(detail);
    }
    let Some(chat) = state.chat.clone() else {
        return crate::market::error(
            ErrorDetail::new(
                ErrorCode::ServiceUnavailable,
                "chat not configured — add an LLM provider to tantra.jsonc",
            )
            .with_context(serde_json::json!({"reason": "chat_not_configured"})),
        );
    };
    let bridge = Arc::clone(&chat.acp);
    let Ok(permit) = Arc::clone(&bridge.slots).try_acquire_owned() else {
        return crate::market::error(
            ErrorDetail::new(ErrorCode::ServiceUnavailable, "too many ACP connections")
                .with_context(serde_json::json!({"reason": "acp_slots_exhausted"})),
        );
    };
    let binder = Arc::new(CallerAcpBinder {
        callers: chat.session_callers(),
        scope: SessionScope::new(
            chat_scope_name(&caller.0, query.workspace.as_deref()),
            RuntimeMode::Live,
        ),
        caller: caller.0.clone(),
        bound: tokio::sync::Mutex::new(HashMap::new()),
    });
    tracing::info!(caller = %caller.0, "acp connection");
    ws.max_message_size(1 << 20)
        .max_frame_size(1 << 20)
        .on_upgrade(move |socket| async move {
            run_acp_socket(socket, bridge, binder).await;
            drop(permit);
        })
}

/// Bridges one WebSocket to an in-process ACP `serve` loop over an in-memory duplex pipe.
async fn run_acp_socket(socket: WebSocket, bridge: Arc<AcpBridge>, binder: Arc<CallerAcpBinder>) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let (srv, cli) = tokio::io::duplex(256 * 1024);
    let (srv_read, srv_write) = tokio::io::split(srv);
    let (cli_read, mut cli_write) = tokio::io::split(cli);
    let (mut sender, mut receiver) = socket.split();

    let host = Arc::clone(&bridge.host);
    let serve_binder: Arc<dyn tantra_agent_acp::SessionBinder> = binder.clone();
    let mut agent = tokio::spawn(async move {
        if let Err(e) = tantra_agent_acp::serve(host, srv_read, srv_write, Some(serve_binder)).await
        {
            debug!("acp serve ended: {e}");
        }
    });

    let mut inbound = tokio::spawn(async move {
        while let Some(Ok(msg)) = receiver.next().await {
            match msg {
                Message::Text(t) => {
                    let mut line = t.replace(['\r', '\n'], " ");
                    line.push('\n');
                    if cli_write.write_all(line.as_bytes()).await.is_err() {
                        break;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        let _ = cli_write.shutdown().await;
    });

    let mut outbound = tokio::spawn(async move {
        let mut reader = BufReader::new(cli_read);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if sender
                        .send(Message::Text(trimmed.to_owned()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
    });

    tokio::select! {
        _ = &mut inbound => {}
        _ = &mut outbound => {}
        _ = &mut agent => {}
    }
    inbound.abort();
    outbound.abort();
    // Dropping the pipe ends gives `serve` EOF; let it finish so it releases the caller
    // bindings of this connection's sessions, aborting only if it overstays.
    // A handle that already completed in the `select!` must not be polled again.
    if !agent.is_finished()
        && tokio::time::timeout(std::time::Duration::from_secs(5), &mut agent)
            .await
            .is_err()
    {
        agent.abort();
    }
    // Backstop for an aborted or panicked `serve`: free whatever it did not release.
    binder.release_all().await;
}
