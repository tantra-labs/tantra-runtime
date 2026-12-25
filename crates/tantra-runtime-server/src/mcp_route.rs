//! `POST/DELETE /api/v2/mcp` (runtime plan 0014 B3, gap 0041).
//!
//! An `initialize` call opens a session bound to the authenticated caller and returns it in
//! `Mcp-Session-Id`. Every later call must send that header, and it is served only to the same
//! caller, so read-only chat tools and `publish_research_dossier` are caller-scoped.
//!
//! No GET stream (405): every response is the JSON-RPC reply.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use serde_json::json;
use tantra_agent_core::SessionId;
use tantra_agent_mcp::RpcMessage;
use tantra_runtime_api::{ErrorCode, ErrorDetail};
use tantra_runtime_engine::runtime::clock::{SystemWallClock, WallClock};

use crate::AppState;
use crate::caller::Caller;
use crate::market::{error, failure};
use tantra_runtime_engine::exec::chat_portfolio::SessionCallers;

/// Header carrying the MCP session key.
pub const MCP_SESSION_HEADER: &str = "mcp-session-id";
/// Maximum live MCP sessions.
pub const MAX_MCP_SESSIONS: usize = 1024;
/// Most open MCP sessions one caller may hold, so one token cannot exhaust the table (and with
/// `MAX_MCP_SESSIONS` well under `SessionCallers`' 4096, chat sockets keep room to bind).
pub const MAX_MCP_SESSIONS_PER_CALLER: usize = 16;
/// Body cap of `POST /mcp`.
pub const MCP_BODY_BYTES: usize = 1024 * 1024;
/// Maximum concurrent MCP calls running on blocking threads.
pub const MAX_CONCURRENT_MCP_CALLS: usize = 8;

fn idle() -> chrono::Duration {
    chrono::Duration::minutes(30)
}

struct McpSessionEntry {
    caller: String,
    session: SessionId,
    last_seen: DateTime<Utc>,
}

/// Caller-bound MCP session table plus the call-concurrency limiter.
pub struct McpSessions {
    inner: tokio::sync::Mutex<HashMap<String, McpSessionEntry>>,
    calls: Arc<tokio::sync::Semaphore>,
}

impl Default for McpSessions {
    fn default() -> Self {
        Self::new()
    }
}

impl McpSessions {
    /// Empty session table.
    pub fn new() -> Self {
        Self {
            inner: tokio::sync::Mutex::new(HashMap::new()),
            calls: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_MCP_CALLS)),
        }
    }

    fn remove_idle(
        map: &mut HashMap<String, McpSessionEntry>,
        now: DateTime<Utc>,
    ) -> Vec<SessionId> {
        let stale: Vec<String> = map
            .iter()
            .filter(|(_, e)| now - e.last_seen > idle())
            .map(|(k, _)| k.clone())
            .collect();
        stale
            .iter()
            .filter_map(|k| map.remove(k).map(|e| e.session))
            .collect()
    }

    /// Drops sessions idle past the limit as of `now` and unregisters them; returns how many.
    /// An O(n) scan with n <= `MAX_MCP_SESSIONS`, run on every `/mcp` request so abandoned
    /// sessions free their quota without waiting for an `initialize` (gap 0045 item 6).
    pub async fn prune_idle(&self, now: DateTime<Utc>, callers: &SessionCallers) -> usize {
        let pruned = Self::remove_idle(&mut *self.inner.lock().await, now);
        let n = pruned.len();
        for sid in pruned {
            callers.unregister(sid).await;
        }
        n
    }

    /// Opens a session for `caller`, pruning idle ones first.
    pub async fn open(
        &self,
        caller: &str,
        callers: &SessionCallers,
    ) -> Result<String, &'static str> {
        self.open_at(caller, callers, SystemWallClock.now()).await
    }

    /// [`Self::open`] as of `now` (the injected clock, gap 0025).
    pub async fn open_at(
        &self,
        caller: &str,
        callers: &SessionCallers,
        now: DateTime<Utc>,
    ) -> Result<String, &'static str> {
        let sid = SessionId::new();
        let key = uuid::Uuid::new_v4().to_string();
        // Prune, check both caps and reserve the slot under one lock, so concurrent
        // `initialize` calls cannot overshoot `MAX_MCP_SESSIONS` or the per-caller quota.
        let (pruned, verdict) = {
            let mut map = self.inner.lock().await;
            let pruned = Self::remove_idle(&mut map, now);
            let mine = map.values().filter(|e| e.caller == caller).count();
            let verdict = if map.len() >= MAX_MCP_SESSIONS {
                Err("mcp_sessions_full")
            } else if mine >= MAX_MCP_SESSIONS_PER_CALLER {
                Err("mcp_caller_session_limit")
            } else {
                map.insert(
                    key.clone(),
                    McpSessionEntry {
                        caller: caller.to_owned(),
                        session: sid,
                        last_seen: now,
                    },
                );
                Ok(())
            };
            (pruned, verdict)
        };
        for stale in pruned {
            callers.unregister(stale).await;
        }
        verdict?;
        if !callers.register(sid, caller).await {
            // Roll the reservation back: the session never became usable.
            self.inner.lock().await.remove(&key);
            return Err("session_registry_full");
        }
        Ok(key)
    }

    /// Resolves `key` for `caller` only (no cross-caller lookup) and refreshes its idle clock.
    pub async fn touch(&self, key: &str, caller: &str) -> Option<SessionId> {
        self.touch_at(key, caller, SystemWallClock.now()).await
    }

    /// [`Self::touch`] as of `now` (the injected clock, gap 0025).
    pub async fn touch_at(&self, key: &str, caller: &str, now: DateTime<Utc>) -> Option<SessionId> {
        let mut map = self.inner.lock().await;
        let entry = map.get_mut(key).filter(|e| e.caller == caller)?;
        entry.last_seen = now;
        Some(entry.session)
    }

    /// Closes `key` if it belongs to `caller`.
    pub async fn close(&self, key: &str, caller: &str, callers: &SessionCallers) -> bool {
        let removed = {
            let mut map = self.inner.lock().await;
            if map.get(key).is_some_and(|e| e.caller == caller) {
                map.remove(key)
            } else {
                None
            }
        };
        match removed {
            Some(e) => {
                callers.unregister(e.session).await;
                true
            }
            None => false,
        }
    }
}

fn no_tools() -> Response {
    error(
        ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            "MCP tool runtime not configured",
        )
        .with_context(json!({"reason": "mcp_not_configured"})),
    )
}

fn missing_header() -> Response {
    failure(
        StatusCode::BAD_REQUEST,
        ErrorDetail::new(
            ErrorCode::ValidationInvalidRequest,
            "missing Mcp-Session-Id header",
        )
        .with_context(json!({"reason": "mcp_session_required"})),
    )
}

fn session_not_found() -> Response {
    failure(
        StatusCode::NOT_FOUND,
        ErrorDetail::new(ErrorCode::NotFound, "unknown MCP session")
            .with_context(json!({"reason": "mcp_session_not_found"})),
    )
}

fn rpc_error(code: i32, message: &str) -> Response {
    axum::Json(json!({
        "jsonrpc": "2.0",
        "id": null,
        "error": {"code": code, "message": message}
    }))
    .into_response()
}

fn session_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get(HeaderName::from_static(MCP_SESSION_HEADER))
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}

tokio::task_local! {
    /// The authenticated caller of the MCP request being handled. The in-process run-job port
    /// reads it, because `RunJobPort` carries no caller (gap 0018); outside a request it is
    /// unset and the port fails closed.
    pub(crate) static MCP_CALLER: String;
}

/// `POST /api/v2/mcp`.
pub async fn post_mcp(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let Some(tools) = state.tools.as_ref() else {
        return no_tools();
    };
    tools
        .mcp_sessions
        .prune_idle(state.clock.now(), &tools.session_callers())
        .await;
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => return rpc_error(-32700, "parse error"),
    };
    if value.is_array() {
        return rpc_error(-32600, "batch requests are not supported");
    }
    let msg: RpcMessage = match serde_json::from_value(value) {
        Ok(m) => m,
        Err(_) => return rpc_error(-32600, "invalid request"),
    };

    let is_init = matches!(&msg, RpcMessage::Request { method, .. } if method == "initialize");
    let (key, sid) = if is_init {
        let key = match tools
            .mcp_sessions
            .open_at(&caller.0, &tools.session_callers(), state.clock.now())
            .await
        {
            Ok(k) => k,
            Err(reason) => {
                return failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    ErrorDetail::new(ErrorCode::ServiceUnavailable, "too many MCP sessions")
                        .with_context(json!({"reason": reason})),
                );
            }
        };
        let Some(sid) = tools
            .mcp_sessions
            .touch_at(&key, &caller.0, state.clock.now())
            .await
        else {
            return session_not_found();
        };
        (key, sid)
    } else {
        let Some(key) = session_key(&headers) else {
            return missing_header();
        };
        let Some(sid) = tools
            .mcp_sessions
            .touch_at(&key, &caller.0, state.clock.now())
            .await
        else {
            return session_not_found();
        };
        (key, sid)
    };

    let Ok(permit) = Arc::clone(&tools.mcp_sessions.calls).acquire_owned().await else {
        return error(ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            "MCP call limiter closed",
        ));
    };
    // Quant tools are synchronous CPU work, so the call runs off the async workers on a
    // blocking thread, capped at `MAX_CONCURRENT_MCP_CALLS`.
    let mcp = Arc::clone(&tools.mcp);
    let handle = tokio::runtime::Handle::current();
    let owner = caller.0.clone();
    // The permit moves into the blocking task, so a client disconnect (which drops this handler
    // future) does not free a slot while the call is still running.
    let out = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        handle.block_on(MCP_CALLER.scope(owner, async move {
            mcp.handle_message_in_session(&msg, Some(sid)).await
        }))
    })
    .await;
    let resp = match out {
        Ok(r) => r,
        Err(_) => {
            return error(ErrorDetail::new(
                ErrorCode::InternalError,
                "mcp call failed",
            ));
        }
    };
    match resp {
        Some(r) => {
            let mut response = axum::Json(r).into_response();
            if is_init && let Ok(v) = HeaderValue::from_str(&key) {
                response
                    .headers_mut()
                    .insert(HeaderName::from_static(MCP_SESSION_HEADER), v);
            }
            response
        }
        None => StatusCode::ACCEPTED.into_response(),
    }
}

/// `DELETE /api/v2/mcp`.
pub async fn delete_mcp(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    headers: HeaderMap,
) -> Response {
    let Some(tools) = state.tools.as_ref() else {
        return no_tools();
    };
    tools
        .mcp_sessions
        .prune_idle(state.clock.now(), &tools.session_callers())
        .await;
    let Some(key) = session_key(&headers) else {
        return missing_header();
    };
    if tools
        .mcp_sessions
        .close(&key, &caller.0, &tools.session_callers())
        .await
    {
        StatusCode::NO_CONTENT.into_response()
    } else {
        session_not_found()
    }
}
