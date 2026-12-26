use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use axum::{
    Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    middleware::Next,
    response::{IntoResponse, Json, Response},
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use tantra_runtime_api::{ApiResponse, ErrorCode, ErrorDetail, ResponseEnvelope};
use tantra_runtime_engine::runtime::clock::{SystemWallClock, WallClock};
use tracing::info;

/// Hex-encoded SHA-256 digest of `s`.
///
/// `tantra-ya-persistence::decisions::sha256_hex` has the same helper, but this
/// crate doesn't depend on `tantra-ya-persistence`, so it's kept local here on
/// top of the `sha2`/`hex` deps this crate already has.
pub(crate) fn sha256_hex(s: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(s.as_bytes());
    hex::encode(hasher.finalize())
}

/// Token info returned by successful validation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenInfo {
    /// Unique identifier for the token (first 8 chars of SHA-256)
    pub token_id: String,
    /// Scopes granted to this token (e.g., "read:market", "write:orders", "research", "operator")
    pub scopes: Vec<String>,
}

/// Auth error codes (matching Python AuthErrorCode)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthErrorCode {
    MissingToken,
    InvalidToken,
    Expired,
    Forbidden,
}

impl std::fmt::Display for AuthErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthErrorCode::MissingToken => write!(f, "missing_token"),
            AuthErrorCode::InvalidToken => write!(f, "invalid_token"),
            AuthErrorCode::Expired => write!(f, "expired"),
            AuthErrorCode::Forbidden => write!(f, "forbidden"),
        }
    }
}

/// Default maximum byte size of the active authentication audit log before rotation (10 MiB).
pub const DEFAULT_AUTH_AUDIT_MAX_BYTES: u64 = 10 * 1024 * 1024;

/// Auth configuration
#[derive(Debug, Clone, Default)]
pub struct AuthConfig {
    /// Path to tokens.toml file; when Some, Bearer token auth is enabled
    pub tokens_file: Option<PathBuf>,
    /// Path to audit log file; when Some, auth decisions are logged here
    pub audit_log_path: Option<PathBuf>,
    /// JWT configuration; when Some, JWT bearer tokens are validated
    pub jwt_config: Option<JwtConfig>,
    /// Maximum active audit log byte size before rotation (`None` uses [`DEFAULT_AUTH_AUDIT_MAX_BYTES`]).
    pub audit_max_bytes: Option<u64>,
}

impl AuthConfig {
    /// Whether any auth mechanism (token file or JWT validator) is configured.
    pub fn is_enabled(&self) -> bool {
        self.tokens_file.is_some() || self.jwt_config.is_some()
    }
}

/// Token record as stored in the token file
#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct TokenRecord {
    token_id: String,
    token_hash: String, // "sha256:<hex>"
    scopes: Vec<String>,
    label: String,
    expires_at: Option<String>,
    created_at: String,
}

impl TokenRecord {
    fn matches_token(&self, token: &str) -> bool {
        if token.is_empty() {
            return false;
        }
        let computed = sha256_hex(token);
        let expected = self
            .token_hash
            .strip_prefix("sha256:")
            .unwrap_or(&self.token_hash);
        computed == expected
    }

    fn is_expired(&self, now: chrono::DateTime<chrono::Utc>) -> bool {
        if let Some(expires_at) = &self.expires_at {
            if let Ok(expiry) = chrono::DateTime::parse_from_rfc3339(expires_at) {
                return now >= expiry;
            }
            true
        } else {
            false
        }
    }
}

/// JWT (RFC 7518) claims for Tantra API token authentication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtClaims {
    /// Subject (token identifier)
    pub sub: String,
    /// Scopes granted to this token (e.g., "read", "trade", "admin")
    pub scopes: Vec<String>,
    /// Issuer identifier
    pub iss: String,
    /// Audience identifier
    pub aud: String,
    /// Expiration time (UNIX timestamp)
    pub exp: usize,
    /// Issued-at time (UNIX timestamp)
    pub iat: usize,
    /// JWT ID for tracking
    pub jti: String,
}

/// JWT authentication configuration
#[derive(Debug, Clone)]
pub struct JwtConfig {
    /// HMAC secret key for token signing/verification
    pub hmac_secret: Option<Vec<u8>>,
    /// RSA public key for token verification (PEM-encoded)
    pub rsa_public_key: Option<String>,
    /// Token issuer
    pub issuer: String,
    /// Token audience
    pub audience: String,
}

/// JWT authentication error codes
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JwtError {
    MissingToken,
    InvalidToken,
    Expired,
    InvalidSignature,
    MissingHmacSecret,
    MissingRsaKey,
    UnknownAlgorithm,
}

impl std::fmt::Display for JwtError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JwtError::MissingToken => write!(f, "missing_token"),
            JwtError::InvalidToken => write!(f, "invalid_token"),
            JwtError::Expired => write!(f, "expired"),
            JwtError::InvalidSignature => write!(f, "invalid_signature"),
            JwtError::MissingHmacSecret => write!(f, "missing_hmac_secret"),
            JwtError::MissingRsaKey => write!(f, "missing_rsa_key"),
            JwtError::UnknownAlgorithm => write!(f, "unknown_algorithm"),
        }
    }
}

impl std::error::Error for JwtError {}

/// File-backed token store
#[derive(Clone)]
pub struct FileTokenStore {
    path: PathBuf,
    records: Arc<RwLock<Vec<TokenRecord>>>,
    last_mtime: Arc<RwLock<std::time::SystemTime>>,
    /// Wall clock for token expiry (gap 0025).
    clock: Arc<dyn WallClock>,
}

impl std::fmt::Debug for FileTokenStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileTokenStore")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl FileTokenStore {
    /// Creates a new file-backed token store and loads the initial token file.
    pub fn new(path: PathBuf) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let store = Self {
            path,
            records: Arc::new(RwLock::new(Vec::new())),
            last_mtime: Arc::new(RwLock::new(std::time::SystemTime::UNIX_EPOCH)),
            clock: Arc::new(SystemWallClock),
        };
        store.reload()?;
        store.spawn_reloader();
        Ok(store)
    }

    /// Injects the wall clock token expiry reads (tests use a fixed clock).
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn WallClock>) -> Self {
        self.clock = clock;
        self
    }

    /// How often the background thread checks the token file for a change.
    const RELOAD_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

    /// Polls the token file on a dedicated thread (never in the request path, gap 0025);
    /// the thread ends once every clone of the store is dropped.
    fn spawn_reloader(&self) {
        let weak = Arc::downgrade(&self.records);
        // Only a weak reference is held between polls, so the store can be dropped.
        let (path, last_mtime) = (self.path.clone(), Arc::clone(&self.last_mtime));
        let spawned = std::thread::Builder::new()
            .name("tantra-token-reload".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(Self::RELOAD_INTERVAL);
                    let Some(records) = weak.upgrade() else {
                        return;
                    };
                    let store = FileTokenStore {
                        path: path.clone(),
                        records,
                        last_mtime: Arc::clone(&last_mtime),
                        clock: Arc::new(SystemWallClock),
                    };
                    if let Err(e) = store.reload() {
                        tracing::warn!(error = %e, "token file reload failed; keeping previous tokens");
                    }
                }
            });
        if let Err(e) = spawned {
            tracing::error!(error = %e, "cannot start the token reload thread");
        }
    }

    fn reload(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mtime = std::fs::metadata(&self.path)?.modified()?;
        {
            let mut last = self.last_mtime.write().unwrap();
            if *last == mtime {
                return Ok(());
            }
            *last = mtime;
        }

        let content = std::fs::read_to_string(&self.path)?;
        let data: HashMap<String, Vec<TokenRecord>> = toml::from_str(&content)?;
        let records = data.get("tokens").cloned().unwrap_or_default();
        info!(
            "Loaded {} token(s) from {}",
            records.len(),
            self.path.display()
        );
        *self.records.write().unwrap() = records;
        Ok(())
    }

    /// Validates a plain token and returns its info.
    ///
    /// Returns `Ok(TokenInfo)` on success, or an `AuthErrorCode` on failure
    /// (missing, invalid, or expired token).
    pub fn validate(&self, token: &str) -> Result<TokenInfo, AuthErrorCode> {
        if token.is_empty() {
            return Err(AuthErrorCode::MissingToken);
        }

        let records = self.records.read().unwrap();
        for record in records.iter() {
            if record.matches_token(token) {
                if record.is_expired(self.clock.now()) {
                    return Err(AuthErrorCode::Expired);
                }
                return Ok(TokenInfo {
                    token_id: record.token_id.clone(),
                    scopes: record.scopes.clone(),
                });
            }
        }
        Err(AuthErrorCode::InvalidToken)
    }
}

/// The scope a route requires, or that it is public (E5-S3, ADR 0023 §2). A route with no row at all is denied by default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteScope {
    /// No token is required; the route is health or metadata.
    Public,
    /// The caller's token must carry this scope.
    Required(&'static str),
    /// Any valid token is enough; no particular scope. The handler acts for the token's own
    /// `token_id` (the `/profile` routes: a token manages only its own profile).
    Authenticated,
}

/// The scope required for a concrete request, or `None` when the route is not in the route
/// registry ([`crate::route_registry`]).
///
/// `None` means the request matched no row: with auth enabled the middleware denies it by
/// default (401/403, design 0006 R0), and the drift guard (`unscoped_routes`) forbids a
/// registered endpoint from ever landing here.
///
/// `HEAD` is looked up as `GET`: the router answers it from the `GET` handler, so it needs the
/// same token and scope.
pub fn scope_for(method: &str, path: &str) -> Option<RouteScope> {
    let method = if method.eq_ignore_ascii_case("HEAD") {
        "GET"
    } else {
        method
    };
    // Routes live under `/api/v2`; only the documentation UI is served at the server root.
    let (root, path) = match path.strip_prefix("/api/v2") {
        Some(rest) if rest.starts_with('/') => (false, rest),
        _ => (true, path),
    };
    crate::route_registry()
        .iter()
        .find(|e| {
            e.root == root && e.method.eq_ignore_ascii_case(method) && path_matches(e.path, path)
        })
        .map(|e| e.scope)
}

/// Whether concrete request `path` matches a route `pattern` whose `{param}`
/// or `:param` segments are single-segment wildcards.
fn path_matches(pattern: &str, path: &str) -> bool {
    let mut want = pattern.split('/');
    let mut got = path.split('/');
    loop {
        match (want.next(), got.next()) {
            (None, None) => return true,
            (Some(pat), Some(seg)) => {
                let wildcard = (pat.starts_with('{') && pat.ends_with('}')) || pat.starts_with(':');
                if wildcard {
                    if seg.is_empty() {
                        return false;
                    }
                } else if pat != seg {
                    return false;
                }
            }
            _ => return false,
        }
    }
}

/// The routes in `routes` (given as `(METHOD, path)` pairs) with no entry in the route
/// registry.
///
/// The drift guard asserts this is empty for [`crate::api_endpoints`] and [`crate::served_routes`]
/// and that a route added without a scope makes it non-empty, so a new endpoint cannot ship
/// as an accidental public route.
pub fn unscoped_routes(routes: &[(&str, &str)]) -> Vec<String> {
    routes
        .iter()
        .filter(|(method, path)| scope_for(method, path).is_none())
        .map(|(method, path)| format!("{method} {path}"))
        .collect()
}

/// The auth layer that wraps a token store
#[derive(Clone)]
pub struct AuthLayer {
    store: Option<FileTokenStore>,
    audit: Option<AuditWriter>,
    jwt_config: Option<JwtConfig>,
    clock: Arc<dyn WallClock>,
}

/// Capacity of the audit queue; a full queue drops the newest line and logs it.
pub(crate) const AUDIT_QUEUE: usize = 4096;

#[derive(Debug, Clone)]
struct AuthAuditPayload {
    ts: String,
    event: &'static str,
    token_id: String,
    route: String,
    method: String,
    decision: String,
    reason: Option<String>,
    required_scope: Option<String>,
    token_scopes: Option<Vec<String>>,
    client_ip: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuthAuditRecord {
    seq: u64,
    ts: String,
    event: String,
    token_id: String,
    route: String,
    method: String,
    decision: String,
    reason: Option<String>,
    required_scope: Option<String>,
    token_scopes: Option<Vec<String>>,
    client_ip: Option<String>,
    prev_hash: String,
    hash: String,
}

fn encode_opt(value: Option<&str>) -> String {
    match value {
        Some(s) => format!("1:{s}"),
        None => "0:".to_string(),
    }
}

fn encode_opt_scopes(value: Option<&[String]>) -> String {
    match value {
        Some(v) => format!("1:{}", serde_json::to_string(v).unwrap_or_default()),
        None => "0:".to_string(),
    }
}

#[allow(clippy::too_many_arguments)]
fn compute_auth_record_hash(
    prev_hash: &str,
    seq: u64,
    ts: &str,
    event: &str,
    token_id: &str,
    route: &str,
    method: &str,
    decision: &str,
    reason: Option<&str>,
    required_scope: Option<&str>,
    token_scopes: Option<&[String]>,
    client_ip: Option<&str>,
) -> String {
    let seq_str = seq.to_string();
    let reason_enc = encode_opt(reason);
    let req_scope_enc = encode_opt(required_scope);
    let scopes_enc = encode_opt_scopes(token_scopes);
    let ip_enc = encode_opt(client_ip);
    tantra_exec_audit::chain_hash_v2(
        prev_hash,
        &[
            seq_str.as_str(),
            ts,
            event,
            token_id,
            route,
            method,
            decision,
            reason_enc.as_str(),
            req_scope_enc.as_str(),
            scopes_enc.as_str(),
            ip_enc.as_str(),
        ],
    )
}

fn rotated_auth_log_path(path: &Path, index: u64) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(format!(".{index}"));
    PathBuf::from(os)
}

fn collect_rotated_auth_logs(path: &Path) -> std::io::Result<Vec<(u64, PathBuf)>> {
    let Some(base_name) = path.file_name().and_then(|n| n.to_str()) else {
        return Ok(Vec::new());
    };
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    if !parent.exists() {
        return Ok(Vec::new());
    }
    let mut rotated = Vec::new();
    for entry in std::fs::read_dir(parent)? {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let Some(suffix) = name
            .strip_prefix(base_name)
            .and_then(|r| r.strip_prefix('.'))
        else {
            continue;
        };
        if !suffix.is_empty()
            && suffix.bytes().all(|b| b.is_ascii_digit())
            && let Ok(idx) = suffix.parse::<u64>()
            && idx >= 1
        {
            rotated.push((idx, entry.path()));
        }
    }
    rotated.sort_by_key(|(idx, _)| *idx);
    Ok(rotated)
}

fn ordered_auth_log_files(path: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut files: Vec<PathBuf> = collect_rotated_auth_logs(path)?
        .into_iter()
        .map(|(_, p)| p)
        .collect();
    if path.exists() {
        files.push(path.to_path_buf());
    }
    Ok(files)
}

fn resume_auth_chain_state(path: &Path) -> (u64, String) {
    let genesis = tantra_exec_audit::genesis();
    let Ok(files) = ordered_auth_log_files(path) else {
        return (0, genesis);
    };
    for file_path in files.iter().rev() {
        let Ok(meta) = std::fs::metadata(file_path) else {
            continue;
        };
        if !meta.is_file() || meta.len() == 0 {
            continue;
        }
        let Ok(file) = std::fs::File::open(file_path) else {
            continue;
        };
        let reader = BufReader::new(file);
        let mut last_non_empty: Option<String> = None;
        for line in reader.lines().map_while(Result::ok) {
            if !line.trim().is_empty() {
                last_non_empty = Some(line);
            }
        }
        if let Some(raw) = last_non_empty {
            if let Ok(rec) = serde_json::from_str::<AuthAuditRecord>(&raw) {
                return (rec.seq, rec.hash);
            }
            tracing::error!(
                path = %file_path.display(),
                "cannot parse last auth audit record while resuming hash chain"
            );
            return (0, genesis);
        }
    }
    (0, genesis)
}

/// Summary returned after verifying a hash-chained authentication audit log trail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthAuditVerification {
    /// Total hash-chained records verified across all files.
    pub records: usize,
    /// Number of audit log files verified (rotated segments plus active file).
    pub files: usize,
}

/// Error returned when authentication audit log verification fails.
#[derive(Debug, thiserror::Error)]
pub enum AuthAuditVerifyError {
    /// Underlying filesystem read error.
    #[error("I/O error reading auth audit log: {0}")]
    Io(#[from] std::io::Error),
    /// Malformed JSON record at `file:line`.
    #[error("failed to parse auth audit record at {}:{line}: {reason}", file.display())]
    Parse {
        /// Path of the file containing the malformed line.
        file: PathBuf,
        /// 1-based line number within `file`.
        line: usize,
        /// Parse error description.
        reason: String,
    },
    /// Hash-chain or sequence discontinuity at `file:line`.
    #[error("auth audit hash chain broken at {}:{line} (seq {seq}): {reason}", file.display())]
    ChainBreak {
        /// Path of the file containing the broken record.
        file: PathBuf,
        /// 1-based line number within `file`.
        line: usize,
        /// Sequence number observed on the failing record.
        seq: u64,
        /// Explanation of the chain break.
        reason: String,
    },
}

/// Verifies the unbroken hash chain and monotonic sequence numbers across rotated `<path>.1`,
/// `<path>.2`, ... segments and the active `<path>` authentication audit log.
pub fn verify_auth_audit_log(path: &Path) -> Result<AuthAuditVerification, AuthAuditVerifyError> {
    let files = ordered_auth_log_files(path)?;
    if files.is_empty() {
        // Trigger standard NotFound I/O error when neither rotated segments nor active log exist.
        let _ = std::fs::File::open(path)?;
    }

    let mut expected_seq: u64 = 1;
    let mut expected_prev = tantra_exec_audit::genesis();
    let mut records: usize = 0;

    for file_path in &files {
        let file = std::fs::File::open(file_path)?;
        let reader = BufReader::new(file);
        for (idx, line_res) in reader.lines().enumerate() {
            let line_no = idx + 1;
            let raw = line_res?;
            let rec: AuthAuditRecord =
                serde_json::from_str(&raw).map_err(|e| AuthAuditVerifyError::Parse {
                    file: file_path.clone(),
                    line: line_no,
                    reason: e.to_string(),
                })?;

            if rec.seq != expected_seq {
                return Err(AuthAuditVerifyError::ChainBreak {
                    file: file_path.clone(),
                    line: line_no,
                    seq: rec.seq,
                    reason: format!("expected seq {expected_seq}, got {}", rec.seq),
                });
            }
            if rec.prev_hash != expected_prev {
                return Err(AuthAuditVerifyError::ChainBreak {
                    file: file_path.clone(),
                    line: line_no,
                    seq: rec.seq,
                    reason: format!("expected prev_hash {expected_prev}, got {}", rec.prev_hash),
                });
            }
            let expected_hash = compute_auth_record_hash(
                &rec.prev_hash,
                rec.seq,
                &rec.ts,
                &rec.event,
                &rec.token_id,
                &rec.route,
                &rec.method,
                &rec.decision,
                rec.reason.as_deref(),
                rec.required_scope.as_deref(),
                rec.token_scopes.as_deref(),
                rec.client_ip.as_deref(),
            );
            if rec.hash != expected_hash {
                return Err(AuthAuditVerifyError::ChainBreak {
                    file: file_path.clone(),
                    line: line_no,
                    seq: rec.seq,
                    reason: format!("hash mismatch: expected {expected_hash}, got {}", rec.hash),
                });
            }

            expected_prev = rec.hash;
            expected_seq += 1;
            records += 1;
        }
    }

    Ok(AuthAuditVerification {
        records,
        files: files.len(),
    })
}

enum AuditCmd {
    Line(Box<AuthAuditPayload>),
    Flush(tokio::sync::oneshot::Sender<()>),
}

/// Hands audit payloads to a single writer thread over a bounded queue (gap 0025), so the auth
/// middleware never does file I/O. The thread hash-chains, rotates on `max_bytes`, appends, and
/// fsyncs once per drained batch.
#[derive(Clone)]
struct AuditWriter {
    tx: tokio::sync::mpsc::Sender<AuditCmd>,
}

impl AuditWriter {
    fn start_with_options(path: PathBuf, capacity: usize, max_bytes: u64) -> Option<Self> {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<AuditCmd>(capacity.max(1));
        std::thread::Builder::new()
            .name("tantra-auth-audit".into())
            .spawn(move || {
                if let Some(parent) = path.parent()
                    && !parent.as_os_str().is_empty()
                    && let Err(e) = std::fs::create_dir_all(parent)
                {
                    tracing::error!(
                        path = %parent.display(),
                        error = %e,
                        "cannot create parent directory for auth audit log"
                    );
                    return;
                }
                let (mut seq, mut prev_hash) = resume_auth_chain_state(&path);
                let Ok(mut file) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                else {
                    tracing::error!(path = %path.display(), "cannot open the auth audit log");
                    return;
                };
                let (mut is_regular_file, mut current_bytes) = match file.metadata() {
                    Ok(m) => (m.is_file(), if m.is_file() { m.len() } else { 0 }),
                    Err(_) => (false, 0),
                };

                while let Some(first_cmd) = rx.blocking_recv() {
                    let mut cmds = vec![first_cmd];
                    while let Ok(more) = rx.try_recv() {
                        cmds.push(more);
                    }

                    let mut batch = String::new();
                    let mut flush_waiters: Vec<tokio::sync::oneshot::Sender<()>> = Vec::new();

                    for cmd in cmds {
                        match cmd {
                            AuditCmd::Line(payload) => {
                                let next_seq = seq + 1;
                                let hash = compute_auth_record_hash(
                                    &prev_hash,
                                    next_seq,
                                    &payload.ts,
                                    payload.event,
                                    &payload.token_id,
                                    &payload.route,
                                    &payload.method,
                                    &payload.decision,
                                    payload.reason.as_deref(),
                                    payload.required_scope.as_deref(),
                                    payload.token_scopes.as_deref(),
                                    payload.client_ip.as_deref(),
                                );
                                let record = AuthAuditRecord {
                                    seq: next_seq,
                                    ts: payload.ts,
                                    event: payload.event.to_string(),
                                    token_id: payload.token_id,
                                    route: payload.route,
                                    method: payload.method,
                                    decision: payload.decision,
                                    reason: payload.reason,
                                    required_scope: payload.required_scope,
                                    token_scopes: payload.token_scopes,
                                    client_ip: payload.client_ip,
                                    prev_hash: prev_hash.clone(),
                                    hash: hash.clone(),
                                };
                                let Ok(mut serialized) = serde_json::to_string(&record) else {
                                    tracing::error!("cannot serialize auth audit record");
                                    continue;
                                };
                                serialized.push('\n');

                                let buffered_bytes = current_bytes.saturating_add(batch.len() as u64);
                                let projected_bytes =
                                    buffered_bytes.saturating_add(serialized.len() as u64);
                                if is_regular_file && buffered_bytes > 0 && projected_bytes > max_bytes {
                                    if !batch.is_empty() {
                                        if let Err(e) = file.write_all(batch.as_bytes()) {
                                            tracing::error!(error = %e, "auth audit write failed");
                                        }
                                        batch.clear();
                                    }
                                    if let Err(e) = file.sync_data() {
                                        tracing::error!(error = %e, "auth audit fsync failed before rotation");
                                    }
                                    drop(file);
                                    let next_index = collect_rotated_auth_logs(&path)
                                        .ok()
                                        .and_then(|v| v.last().map(|(idx, _)| idx + 1))
                                        .unwrap_or(1);
                                    let rotated = rotated_auth_log_path(&path, next_index);
                                    if let Err(e) = std::fs::rename(&path, &rotated) {
                                        tracing::error!(
                                            from = %path.display(),
                                            to = %rotated.display(),
                                            error = %e,
                                            "auth audit log rotation rename failed"
                                        );
                                    }
                                    match std::fs::OpenOptions::new()
                                        .create(true)
                                        .append(true)
                                        .open(&path)
                                    {
                                        Ok(fresh) => {
                                            file = fresh;
                                            let (reg, len) = match file.metadata() {
                                                Ok(m) => (
                                                    m.is_file(),
                                                    if m.is_file() { m.len() } else { 0 },
                                                ),
                                                Err(_) => (false, 0),
                                            };
                                            is_regular_file = reg;
                                            current_bytes = len;
                                        }
                                        Err(e) => {
                                            tracing::error!(
                                                path = %path.display(),
                                                error = %e,
                                                "cannot reopen auth audit log after rotation"
                                            );
                                            for waiter in flush_waiters {
                                                let _ = waiter.send(());
                                            }
                                            return;
                                        }
                                    }
                                }

                                seq = next_seq;
                                prev_hash = hash;
                                batch.push_str(&serialized);
                            }
                            AuditCmd::Flush(waiter) => {
                                flush_waiters.push(waiter);
                            }
                        }
                    }

                    if !batch.is_empty() {
                        let written = batch.len() as u64;
                        let io_res = file.write_all(batch.as_bytes()).and_then(|()| {
                            if is_regular_file {
                                file.sync_data()
                            } else {
                                Ok(())
                            }
                        });
                        if let Err(e) = io_res {
                            tracing::error!(error = %e, "auth audit write failed");
                        } else if is_regular_file {
                            current_bytes = current_bytes.saturating_add(written);
                        }
                    } else if !flush_waiters.is_empty()
                        && is_regular_file
                        && let Err(e) = file.sync_data()
                    {
                        tracing::error!(error = %e, "auth audit flush failed");
                    }

                    for waiter in flush_waiters {
                        let _ = waiter.send(());
                    }
                }
            })
            .map_err(|e| tracing::error!(error = %e, "cannot start the auth audit thread"))
            .ok()?;
        Some(Self { tx })
    }

    fn send(&self, payload: AuthAuditPayload) {
        if self.tx.try_send(AuditCmd::Line(Box::new(payload))).is_err() {
            tracing::error!("auth audit queue full or closed; line dropped");
        }
    }

    async fn flush(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.tx.send(AuditCmd::Flush(tx)).await.is_ok() {
            let _ = rx.await;
        }
    }
}

impl AuthLayer {
    /// Creates a new auth layer with the given token store and audit log path.
    pub fn new(
        store: FileTokenStore,
        audit_log_path: Option<PathBuf>,
        jwt_config: Option<JwtConfig>,
    ) -> Self {
        Self::from_parts(Some(store), audit_log_path, jwt_config)
    }

    /// Creates an auth layer from an optional token store: a JWT-only deployment has no token file.
    pub fn from_parts(
        store: Option<FileTokenStore>,
        audit_log_path: Option<PathBuf>,
        jwt_config: Option<JwtConfig>,
    ) -> Self {
        Self::from_parts_with_audit_capacity(store, audit_log_path, jwt_config, AUDIT_QUEUE)
    }

    /// Like [`Self::from_parts`], with an explicit audit queue capacity (gap 0025 seam; a
    /// full queue drops the newest line instead of blocking the request).
    pub fn from_parts_with_audit_capacity(
        store: Option<FileTokenStore>,
        audit_log_path: Option<PathBuf>,
        jwt_config: Option<JwtConfig>,
        audit_capacity: usize,
    ) -> Self {
        Self::from_parts_with_audit_options(
            store,
            audit_log_path,
            jwt_config,
            audit_capacity,
            DEFAULT_AUTH_AUDIT_MAX_BYTES,
        )
    }

    /// Like [`Self::from_parts_with_audit_capacity`], with an explicit active audit log rotation
    /// size threshold `max_bytes`.
    pub fn from_parts_with_audit_options(
        store: Option<FileTokenStore>,
        audit_log_path: Option<PathBuf>,
        jwt_config: Option<JwtConfig>,
        audit_capacity: usize,
        max_bytes: u64,
    ) -> Self {
        Self {
            store,
            audit: audit_log_path
                .and_then(|p| AuditWriter::start_with_options(p, audit_capacity, max_bytes)),
            jwt_config,
            clock: Arc::new(SystemWallClock),
        }
    }

    /// Flushes any queued authentication audit records to disk.
    pub async fn flush_audit(&self) {
        if let Some(writer) = &self.audit {
            writer.flush().await;
        }
    }

    /// Injects the wall clock for audit timestamps and JWT checks (gap 0025).
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn WallClock>) -> Self {
        self.store = self.store.map(|s| s.with_clock(Arc::clone(&clock)));
        self.clock = clock;
        self
    }

    pub(crate) fn required_scope(method: &str, path: &str) -> Option<&'static str> {
        match scope_for(method, path) {
            Some(RouteScope::Required(scope)) => Some(scope),
            // Public, one that needs a token but no scope, or a route the table does not know
            // (`extract` denies that by default; the drift guard keeps real routes out of it).
            Some(RouteScope::Authenticated) | Some(RouteScope::Public) | None => None,
        }
    }
}

/// Audit log entry for auth decisions
#[derive(Debug)]
struct AuditEntry<'a> {
    token_id: Option<&'a str>,
    route: &'a str,
    method: &'a str,
    decision: &'a str,
    reason: Option<&'a str>,
    required_scope: Option<&'a str>,
    token_scopes: Option<&'a [String]>,
    client_ip: Option<&'a str>,
}

impl AuthLayer {
    fn audit(&self, entry: AuditEntry<'_>) {
        if let Some(writer) = &self.audit {
            writer.send(AuthAuditPayload {
                ts: self.clock.now().to_rfc3339(),
                event: "auth.decision",
                token_id: entry.token_id.unwrap_or("unknown").to_string(),
                route: entry.route.to_string(),
                method: entry.method.to_string(),
                decision: entry.decision.to_string(),
                reason: entry.reason.map(str::to_string),
                required_scope: entry.required_scope.map(str::to_string),
                token_scopes: entry.token_scopes.map(|s| s.to_vec()),
                client_ip: entry.client_ip.map(str::to_string),
            });
        }
    }

    fn deny_unscoped(
        &self,
        path: &str,
        method: &str,
        info: &TokenInfo,
        client_ip: Option<&str>,
    ) -> (StatusCode, Json<ResponseEnvelope<serde_json::Value>>) {
        self.audit(AuditEntry {
            token_id: Some(&info.token_id),
            route: path,
            method,
            decision: "denied",
            reason: Some("no_scope_row"),
            required_scope: None,
            token_scopes: Some(&info.scopes),
            client_ip,
        });
        let detail = ErrorDetail::new(
            ErrorCode::Forbidden,
            "route has no scope row; denied by default (design 0006 R0)",
        );
        (StatusCode::FORBIDDEN, Json(ApiResponse::error(detail)))
    }

    /// Extract token info from request, enforcing scope.
    /// Returns None if route is public (or a CORS preflight). A route with no scope row is
    /// denied: 401 without a valid token, 403 with one.
    pub async fn extract(
        &self,
        method: &str,
        path: &str,
        headers: &HeaderMap,
        client_ip: Option<&str>,
    ) -> Result<Option<TokenInfo>, (StatusCode, Json<ResponseEnvelope<serde_json::Value>>)> {
        let scope = scope_for(method, path);
        let required = Self::required_scope(method, path);
        // A route with no scope row is denied by default (design 0006 R0); only CORS preflight,
        // which carries no credentials, is let through to the CORS layer's answer.
        let unscoped = scope.is_none();
        if unscoped
            && method.eq_ignore_ascii_case("OPTIONS")
            && headers.contains_key(axum::http::header::ACCESS_CONTROL_REQUEST_METHOD)
        {
            return Ok(None);
        }
        let any_token = scope == Some(RouteScope::Authenticated) || unscoped;
        if required.is_none() && !any_token {
            return Ok(None);
        }

        let auth_header = headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .map(|s| s.trim());

        let token = match auth_header {
            Some(t) if !t.is_empty() => t,
            _ => {
                self.audit(AuditEntry {
                    token_id: None,
                    route: path,
                    method,
                    decision: "denied",
                    reason: Some("missing_token"),
                    required_scope: required,
                    token_scopes: None,
                    client_ip,
                });
                let detail = ErrorDetail::new(
                    ErrorCode::Unauthorized,
                    "Authorization header missing or not Bearer",
                );
                return Err((StatusCode::UNAUTHORIZED, Json(ApiResponse::error(detail))));
            }
        };

        // First, try file-based token validation (backward compatible)
        if let Some(info) = self.store.as_ref().and_then(|st| st.validate(token).ok()) {
            if unscoped {
                return Err(self.deny_unscoped(path, method, &info, client_ip));
            }
            if required.is_some_and(|r| !info.scopes.iter().any(|s| s == r)) {
                let required = required.unwrap_or_default();
                self.audit(AuditEntry {
                    token_id: Some(&info.token_id),
                    route: path,
                    method,
                    decision: "denied",
                    reason: Some("forbidden"),
                    required_scope: Some(required),
                    token_scopes: Some(&info.scopes),
                    client_ip,
                });
                let detail = ErrorDetail::new(
                    ErrorCode::Forbidden,
                    format!("Token does not have required scope: {}", required),
                )
                .with_context(serde_json::json!({
                    "required_scope": required,
                    "token_scopes": info.scopes,
                    "token_id": info.token_id,
                }));
                return Err((StatusCode::FORBIDDEN, Json(ApiResponse::error(detail))));
            }

            self.audit(AuditEntry {
                token_id: Some(&info.token_id),
                route: path,
                method,
                decision: "granted",
                reason: None,
                required_scope: required,
                token_scopes: Some(&info.scopes),
                client_ip,
            });
            return Ok(Some(info));
        }

        // Fall back to JWT validation if file token failed and JWT config is available
        if let Some(config) = &self.jwt_config {
            match validate_jwt(token, config, self.clock.now()) {
                Ok(info) => {
                    if unscoped {
                        return Err(self.deny_unscoped(path, method, &info, client_ip));
                    }
                    if required.is_some_and(|r| !info.scopes.iter().any(|s| s == r)) {
                        let required = required.unwrap_or_default();
                        self.audit(AuditEntry {
                            token_id: Some(&info.token_id),
                            route: path,
                            method,
                            decision: "denied",
                            reason: Some("forbidden"),
                            required_scope: Some(required),
                            token_scopes: Some(&info.scopes),
                            client_ip,
                        });
                        let detail = ErrorDetail::new(
                            ErrorCode::Forbidden,
                            format!("Token does not have required scope: {}", required),
                        )
                        .with_context(serde_json::json!({
                            "required_scope": required,
                            "token_scopes": info.scopes,
                            "token_id": info.token_id,
                        }));
                        return Err((StatusCode::FORBIDDEN, Json(ApiResponse::error(detail))));
                    }

                    self.audit(AuditEntry {
                        token_id: Some(&info.token_id),
                        route: path,
                        method,
                        decision: "granted",
                        reason: None,
                        required_scope: required,
                        token_scopes: Some(&info.scopes),
                        client_ip,
                    });
                    return Ok(Some(info));
                }
                Err(code) => {
                    let (reason, status) = match code {
                        JwtError::MissingToken => ("missing_token", StatusCode::UNAUTHORIZED),
                        JwtError::InvalidToken => ("invalid_token", StatusCode::UNAUTHORIZED),
                        JwtError::Expired => ("expired", StatusCode::UNAUTHORIZED),
                        JwtError::InvalidSignature => {
                            ("invalid_signature", StatusCode::UNAUTHORIZED)
                        }
                        JwtError::MissingHmacSecret => {
                            ("missing_hmac_secret", StatusCode::INTERNAL_SERVER_ERROR)
                        }
                        JwtError::MissingRsaKey => {
                            ("missing_rsa_key", StatusCode::INTERNAL_SERVER_ERROR)
                        }
                        JwtError::UnknownAlgorithm => {
                            ("unknown_algorithm", StatusCode::INTERNAL_SERVER_ERROR)
                        }
                    };
                    self.audit(AuditEntry {
                        token_id: None,
                        route: path,
                        method,
                        decision: "denied",
                        reason: Some(reason),
                        required_scope: required,
                        token_scopes: None,
                        client_ip,
                    });
                    let detail = ErrorDetail::new(
                        ErrorCode::Unauthorized,
                        format!("Token validation failed: {}", code),
                    );
                    return Err((status, Json(ApiResponse::error(detail))));
                }
            }
        }

        // No JWT config and file token failed
        let detail = ErrorDetail::new(
            ErrorCode::Unauthorized,
            "Authorization header missing or not Bearer",
        );
        Err((StatusCode::UNAUTHORIZED, Json(ApiResponse::error(detail))))
    }
}

/// Extract client IP from request
fn client_ip(req: &Request) -> Option<String> {
    req.headers()
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(|s| s.trim().to_string())
        .or_else(|| {
            req.extensions()
                .get::<std::net::SocketAddr>()
                .map(|addr| addr.ip().to_string())
        })
}

/// Request marker the auth middleware sets on every request it sees, so a handler can tell
/// "auth is off" (no marker) from "auth is on but no token reached me" (marker, no
/// [`TokenInfo`]), which must never run as a default user.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AuthEnforced;

/// Axum middleware that enforces auth
pub async fn auth_middleware(
    State(auth_layer): State<Arc<AuthLayer>>,
    mut req: Request,
    next: Next,
) -> Response {
    req.extensions_mut().insert(AuthEnforced);
    let method = req.method().as_str().to_string();
    let path = req.uri().path().to_string();
    let headers = req.headers().clone();
    let ip = client_ip(&req);

    // Check auth before proceeding
    match auth_layer
        .extract(&method, &path, &headers, ip.as_deref())
        .await
    {
        Ok(Some(token_info)) => {
            // Insert token info into extensions for handlers that need it
            let mut req = req;
            req.extensions_mut().insert(token_info);
            next.run(req).await
        }
        Ok(None) => {
            // Public route
            next.run(req).await
        }
        Err((status, json)) => (status, json).into_response(),
    }
}

/// Extension trait to add auth to router
pub trait AuthRouterExt {
    fn with_auth(self, auth_layer: Arc<AuthLayer>) -> Self;
}

impl<S: Clone + Send + Sync + 'static> AuthRouterExt for Router<S> {
    fn with_auth(self, auth_layer: Arc<AuthLayer>) -> Self {
        self.layer(axum::middleware::from_fn_with_state(
            auth_layer,
            auth_middleware,
        ))
    }
}

/// Validate a JWT bearer token.
///
/// Supports two signing methods:
/// - `HS256` with an HMAC secret key
/// - `RS256` with an RSA public key
///
/// `now` is the injected wall clock's reading (gap 0025).
///
/// Returns `Ok(TokenInfo)` on success, or `JwtError` on failure.
pub fn validate_jwt(
    token: &str,
    config: &JwtConfig,
    now: chrono::DateTime<Utc>,
) -> Result<TokenInfo, JwtError> {
    if token.is_empty() {
        return Err(JwtError::MissingToken);
    }

    // Both branches below check `iss`/`aud`/`exp`/`iat` manually against `config`, so the
    // library's own claim validation is disabled here to avoid double (and differently
    // configured) enforcement; `jsonwebtoken` still verifies the signature.
    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::HS256);
    validation.validate_exp = false;
    validation.validate_aud = false;
    validation.required_spec_claims.clear();

    // Try HS256 first (HMAC)
    if let Some(hmac_secret) = &config.hmac_secret {
        let key = jsonwebtoken::DecodingKey::from_secret(hmac_secret);
        match jsonwebtoken::decode::<JwtClaims>(token, &key, &validation) {
            Ok(data) => {
                // Verify issuer and audience
                if data.claims.iss != config.issuer {
                    return Err(JwtError::InvalidToken);
                }
                if data.claims.aud != config.audience {
                    return Err(JwtError::InvalidToken);
                }

                // Check expiration
                let now = now.timestamp() as usize;
                if now < data.claims.iat || now > data.claims.exp {
                    return Err(JwtError::Expired);
                }

                return Ok(TokenInfo {
                    token_id: data.claims.sub.clone(),
                    scopes: data.claims.scopes.clone(),
                });
            }
            Err(_) => {
                // Not a valid HS256 token (wrong key, signature, or shape); try RSA.
            }
        }
    }

    // Try RS256 (RSA public key verification)
    if let Some(rsa_pem) = &config.rsa_public_key {
        let key = match jsonwebtoken::DecodingKey::from_rsa_pem(rsa_pem.as_bytes()) {
            Ok(key) => key,
            Err(_) => return Err(JwtError::MissingRsaKey),
        };
        let mut rsa_validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
        rsa_validation.validate_exp = false;
        rsa_validation.validate_aud = false;
        rsa_validation.required_spec_claims.clear();

        match jsonwebtoken::decode::<JwtClaims>(token, &key, &rsa_validation) {
            Ok(data) => {
                // Verify issuer and audience
                if data.claims.iss != config.issuer {
                    return Err(JwtError::InvalidToken);
                }
                if data.claims.aud != config.audience {
                    return Err(JwtError::InvalidToken);
                }

                // Check expiration
                let now = now.timestamp() as usize;
                if now < data.claims.iat || now > data.claims.exp {
                    return Err(JwtError::Expired);
                }

                return Ok(TokenInfo {
                    token_id: data.claims.sub.clone(),
                    scopes: data.claims.scopes.clone(),
                });
            }
            Err(_) => {
                return Err(JwtError::InvalidSignature);
            }
        }
    }

    // No suitable key configured
    if config.hmac_secret.is_none() && config.rsa_public_key.is_none() {
        return Err(JwtError::MissingHmacSecret);
    }

    Err(JwtError::MissingRsaKey)
}
