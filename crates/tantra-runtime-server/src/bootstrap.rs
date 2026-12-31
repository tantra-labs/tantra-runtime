//! Pure-Rust server bootstrap configuration and lifecycle runner for `tantra serve`.
//!
//! Market data is loaded once at start-up (a missing or unreadable directory fails before any
//! socket binds), then `tantra-ya-api-rest` serves it until graceful shutdown (`SIGINT` /
//! `SIGTERM` or an explicit shutdown future).
//!
//! With `bar_ingest = true`, `POST /bars` feeds a bounded queue drained by the bar pump (fills and
//! quotes follow). Shutdown drops the sender, waits for the pump to drain, and reports counts.
//!
//! With `fill_model = FillModel::L2` and `ticks = Some(...)`, REST backtests match against quote
//! and trade ticks from an ADR 0030 NDJSON file or Parquet tick store directory.

use std::future::Future;
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::FileTokenStore;
use anyhow::{Context, Result, bail};
use futures::future::BoxFuture;
use tantra_core::TradingState;
use tantra_risk::{RiskStrictness, SharedRiskEngine};
use tantra_runtime_engine::actors::{LiveExecution, LiveExecutionConfig, LiveStartError, Strategy};
use tantra_runtime_engine::runtime::market_feed::{InMemoryTickReader, ParquetTickStore};
use tantra_runtime_engine::strategy::config::{ExecutionConfig, FillModel};

use crate::{
    ApiConfig, AppState, BarPumpReport, JwtConfig, RetentionPolicy, RunServiceConfig,
    ShutdownReport,
};

/// Environment variable that explicitly overrides the fail-closed check on unauthenticated
/// non-loopback binds (`1`, `true`, `yes`, or `on`).
pub const ALLOW_INSECURE_BIND_ENV: &str = "TANTRA_ALLOW_INSECURE_BIND";

/// Typed startup error raised during fail-closed bind validation or router assembly.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StartupError {
    /// Refused to bind a non-loopback socket address without authentication or explicit override.
    #[error(
        "refusing to bind non-loopback address {addr} without authentication (--tokens-file, \
         --jwt-rsa-key, or auth.jwt_secret_file in the `server` block of tantra.jsonc); pass \
         --allow-insecure-bind or set {ALLOW_INSECURE_BIND_ENV}=1 to override explicitly"
    )]
    UnauthenticatedNonLoopback {
        /// Requested non-loopback socket address.
        addr: SocketAddr,
    },
    /// `TANTRA_ALLOW_INSECURE_BIND` held a value that is not a recognized boolean.
    #[error(
        "invalid {ALLOW_INSECURE_BIND_ENV} value {value:?}; expected true/1/yes/on or false/0/no/off"
    )]
    InvalidInsecureBindEnv {
        /// Raw environment variable value.
        value: String,
    },
    /// Reading or parsing a configured bearer `--tokens-file` failed.
    #[error("failed to load token file {}: {reason}", path.display())]
    TokenFileLoad {
        /// Configured token file path.
        path: PathBuf,
        /// Underlying I/O or TOML parse reason.
        reason: String,
    },
}

/// Parses a boolean override flag from `TANTRA_ALLOW_INSECURE_BIND`.
pub fn parse_allow_insecure_bind_flag(raw: &str) -> std::result::Result<bool, StartupError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "" | "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(StartupError::InvalidInsecureBindEnv {
            value: raw.to_string(),
        }),
    }
}

/// Reads [`ALLOW_INSECURE_BIND_ENV`] from the process environment (`false` when unset).
pub fn allow_insecure_bind_from_env() -> std::result::Result<bool, StartupError> {
    match std::env::var(ALLOW_INSECURE_BIND_ENV) {
        Ok(raw) => parse_allow_insecure_bind_flag(&raw),
        Err(std::env::VarError::NotPresent) => Ok(false),
        Err(std::env::VarError::NotUnicode(_)) => Err(StartupError::InvalidInsecureBindEnv {
            value: "<non-unicode>".to_string(),
        }),
    }
}

/// Validates fail-closed bind security: non-loopback addresses require authentication unless
/// `allow_insecure_bind` is explicitly enabled.
pub fn validate_bind_security(
    addr: SocketAddr,
    auth_enabled: bool,
    allow_insecure_bind: bool,
) -> std::result::Result<(), StartupError> {
    if addr.ip().is_loopback() || auth_enabled || allow_insecure_bind {
        return Ok(());
    }
    Err(StartupError::UnauthenticatedNonLoopback { addr })
}

/// The one bind-security check every serve path runs: folds `TANTRA_ALLOW_INSECURE_BIND` into
/// `allow_insecure_bind`, fails closed on an unauthenticated non-loopback `addr`, and returns
/// the effective override.
pub fn check_bind_security(
    addr: SocketAddr,
    auth_enabled: bool,
    allow_insecure_bind: bool,
) -> std::result::Result<bool, StartupError> {
    let allow = allow_insecure_bind || allow_insecure_bind_from_env()?;
    validate_bind_security(addr, auth_enabled, allow)?;
    Ok(allow)
}

fn insecure_bind_override_warning(addr: SocketAddr, auth_enabled: bool) -> Option<String> {
    if auth_enabled || addr.ip().is_loopback() {
        return None;
    }
    Some(format!(
        "warning: listening on non-loopback {addr} without auth or TLS \
         (explicitly permitted via allow_insecure_bind / {ALLOW_INSECURE_BIND_ENV})"
    ))
}

/// Parses a `--trading-state` wire spelling (`active`, `reducing`, or `halted`) into
/// [`tantra_core::TradingState`] (ADR 0018 decision 2).
pub fn parse_trading_state(raw: &str) -> Result<TradingState, String> {
    match raw {
        "active" => Ok(TradingState::Active),
        "reducing" => Ok(TradingState::Paused { resume_at: None }),
        "halted" => Ok(TradingState::Halted {
            reason: "operator halt via `--trading-state halted`".to_string(),
        }),
        other => Err(format!(
            "unknown trading state {other:?}; expected active, reducing or halted"
        )),
    }
}

/// Parses an operator `trading-state set` spelling (case-insensitive) into
/// [`tantra_core::TradingState`].
pub fn parse_trading_state_command(raw: &str) -> Result<TradingState> {
    let new_state = match raw.to_lowercase().as_str() {
        "active" => TradingState::Active,
        "reducing" => TradingState::Paused { resume_at: None },
        "halted" => TradingState::Halted {
            reason: "operator halt via `tantra trading-state set`".to_string(),
        },
        other => {
            bail!("unknown trading state {other:?}; expected active, reducing or halted")
        }
    };
    Ok(new_state)
}

/// Maps [`tantra_core::TradingState`] onto the flat [`tantra_runtime_api::TradingState`] wire enum.
pub fn to_api_trading_state(state: TradingState) -> tantra_runtime_api::TradingState {
    match state {
        TradingState::Active => tantra_runtime_api::TradingState::Active,
        TradingState::Paused { .. } => tantra_runtime_api::TradingState::Reducing,
        TradingState::Halted { .. } => tantra_runtime_api::TradingState::Halted,
    }
}

/// Parses a `--fill-model` wire spelling (`bar_fill`, `bar_fill_through`, or `l2`).
pub fn parse_fill_model(raw: &str) -> Result<FillModel, String> {
    match raw {
        "bar_fill" => Ok(FillModel::BarFill),
        "bar_fill_through" => Ok(FillModel::BarFillThrough),
        "l2" => Ok(FillModel::L2),
        other => Err(format!(
            "unknown fill model {other:?}; expected bar_fill, bar_fill_through or l2"
        )),
    }
}

/// Run storage, concurrency, and retention tunables (ADR 0017 decisions 3–5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeRunsConfig {
    /// Directory holding one sub-directory per run (`manifest.json` + `events.ndjson`).
    pub journals_dir: PathBuf,
    /// Directory holding one JSON profile per user (`/profile` routes); created on first write.
    pub profiles_dir: PathBuf,
    /// Directory holding one JSON portfolio per user (`/portfolio` routes); created on first write.
    pub portfolios_dir: PathBuf,
    /// Directory holding one JSON file per research dossier per user (`/research/dossiers`, gap
    /// 0041); created on first write.
    pub dossiers_dir: PathBuf,
    /// Optional NDJSON file each `PUT /trading-state` change is appended to (ADR 0018 decision 7).
    pub operator_journal: Option<PathBuf>,
    /// Worker threads, one backtest each (`None` = available parallelism; must be `>= 1` if `Some`).
    pub max_concurrent_runs: Option<u64>,
    /// Maximum pending runs in the queue before `POST /backtests` answers 429 (must be `>= 1`).
    pub max_queued_runs: u64,
    /// Seconds a stopping server waits for running runs before cancelling them.
    pub shutdown_grace_secs: u64,
    /// Finished runs that always survive start-up retention.
    pub keep_runs: u64,
    /// Finished runs younger than this many days survive start-up retention.
    pub keep_days: u64,
}

impl Default for ServeRunsConfig {
    fn default() -> Self {
        Self {
            journals_dir: PathBuf::from("data/journals"),
            profiles_dir: PathBuf::from("data/profiles"),
            portfolios_dir: PathBuf::from("data/portfolios"),
            dossiers_dir: PathBuf::from("data/dossiers"),
            operator_journal: None,
            max_concurrent_runs: None,
            max_queued_runs: 64,
            shutdown_grace_secs: 10,
            keep_runs: 1_000,
            keep_days: 30,
        }
    }
}

impl ServeRunsConfig {
    /// Validates non-zero pool and queue bounds.
    pub fn validate(&self) -> Result<()> {
        if self.max_concurrent_runs == Some(0) {
            bail!("--max-concurrent-runs must be >= 1");
        }
        if self.max_queued_runs == 0 {
            bail!("--max-queued-runs must be >= 1");
        }
        Ok(())
    }

    /// Converts these flags into a [`RunServiceConfig`].
    pub fn service_config(&self) -> RunServiceConfig {
        let defaults = RunServiceConfig::default();
        RunServiceConfig {
            max_concurrent: self
                .max_concurrent_runs
                .map_or(defaults.max_concurrent, clamp_usize),
            max_queued: clamp_usize(self.max_queued_runs),
            shutdown_grace: Duration::from_secs(self.shutdown_grace_secs),
            retention: RetentionPolicy {
                keep_runs: clamp_usize(self.keep_runs),
                keep_days: self.keep_days,
            },
        }
    }
}

/// Authentication configuration for `tantra serve` (ADR 0023, E11-S8, Phase 6.2).
#[derive(Clone, PartialEq, Eq)]
pub struct ServeAuthConfig {
    /// Path to `tokens.toml`. When set, Bearer token auth is enabled and hot-reloaded.
    pub tokens_file: Option<PathBuf>,
    /// Path to NDJSON auth audit log file (defaults to `{journals_dir}/audit.log` when `tokens_file` is set).
    pub audit_log_file: Option<PathBuf>,
    /// HMAC secret for HS256 JWT bearer token verification.
    pub jwt_secret: Option<String>,
    /// Path to PEM-encoded RSA public key for RS256 JWT verification.
    pub jwt_rsa_key: Option<PathBuf>,
    /// Expected JWT `iss` claim (default `"honba"`).
    pub jwt_issuer: String,
    /// Expected JWT `aud` claim (default `"tantra-api"`).
    pub jwt_audience: String,
}

impl std::fmt::Debug for ServeAuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeAuthConfig")
            .field("tokens_file", &self.tokens_file)
            .field("audit_log_file", &self.audit_log_file)
            .field(
                "jwt_secret",
                &self.jwt_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("jwt_rsa_key", &self.jwt_rsa_key)
            .field("jwt_issuer", &self.jwt_issuer)
            .field("jwt_audience", &self.jwt_audience)
            .finish()
    }
}

impl Default for ServeAuthConfig {
    fn default() -> Self {
        Self {
            tokens_file: None,
            audit_log_file: None,
            jwt_secret: None,
            jwt_rsa_key: None,
            jwt_issuer: "honba".to_string(),
            jwt_audience: "tantra-api".to_string(),
        }
    }
}

impl ServeAuthConfig {
    /// Returns `true` when either token-file or JWT bearer auth is configured.
    pub fn is_enabled(&self) -> bool {
        self.tokens_file.is_some() || self.jwt_secret.is_some() || self.jwt_rsa_key.is_some()
    }
}

/// Live bar feed configuration behind `POST /bars`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeIngestConfig {
    /// Accept bars on `POST /bars` and feed them to the simulated market.
    pub bar_ingest: bool,
    /// Maximum queued bars before `POST /bars` answers 429 (must be `>= 1`).
    pub bar_ingest_capacity: u64,
}

impl Default for ServeIngestConfig {
    fn default() -> Self {
        Self {
            bar_ingest: false,
            bar_ingest_capacity: 1_024,
        }
    }
}

impl ServeIngestConfig {
    /// Validates queue capacity bounds.
    pub fn validate(&self) -> Result<()> {
        if self.bar_ingest_capacity == 0 {
            bail!("--bar-ingest-capacity must be >= 1");
        }
        Ok(())
    }
}

/// Pre-trade risk limit configuration for write routes (ADR 0018 decision 8).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServeRiskConfig {
    /// Optional TOML file containing a `[risk]` table.
    pub risk_config: Option<PathBuf>,
}

/// Regulatory audit trail settings for live execution (plan `0029-one-audit-sink`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServeAuditConfig {
    /// Optional directory for the hash-chained SEBI order-lifecycle audit journal.
    pub journal_dir: Option<PathBuf>,
}

/// Order placement settings.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServeOrdersConfig {
    /// Hold placements in an approval queue of this size (1..=10_000); off when `None`.
    pub approval_queue_size: Option<usize>,
    /// How long a held placement may wait for an operator; 30 minutes when `None`.
    pub approval_ttl: Option<std::time::Duration>,
    /// How long finished orders stay replayable and restorable; 30 days when `None`.
    pub order_retention: Option<std::time::Duration>,
}

impl ServeOrdersConfig {
    /// Rejects an out-of-range approval queue size or approval TTL (1 minute to 24 hours).
    pub fn validate(&self) -> Result<()> {
        if let Some(n) = self.approval_queue_size {
            anyhow::ensure!(
                (1..=10_000).contains(&n),
                "approval queue size must be within 1..=10000, got {n}"
            );
        }
        if let Some(ttl) = self.approval_ttl {
            anyhow::ensure!(
                (std::time::Duration::from_secs(60)..=std::time::Duration::from_secs(86_400))
                    .contains(&ttl),
                "approval ttl must be within 1 minute..=24 hours, got {ttl:?}"
            );
        }
        if let Some(d) = self.order_retention {
            anyhow::ensure!(
                (std::time::Duration::from_secs(86_400)
                    ..=std::time::Duration::from_secs(365 * 86_400))
                    .contains(&d),
                "order retention must be within 1..=365 days, got {d:?}"
            );
        }
        Ok(())
    }
}

/// Fill model and tick source configuration for REST backtests (ADR 0030).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServeFillConfig {
    /// Fill model (`BarFill`, `BarFillThrough`, or `L2`). Defaults to `BarFill`.
    pub fill_model: Option<FillModel>,
    /// NDJSON ticks file or Parquet tick store directory required when `fill_model == Some(FillModel::L2)`.
    pub ticks: Option<PathBuf>,
}

/// Loaded tick source behind [`ServeFillConfig::ticks`].
pub enum TickSource {
    /// Versioned NDJSON ticks file loaded into memory.
    Ndjson(InMemoryTickReader),
    /// Persistent Parquet tick store directory.
    Parquet(ParquetTickStore),
}

impl ServeFillConfig {
    /// Resolves execution config and validates/opens the tick source.
    pub fn resolve(&self) -> Result<(ExecutionConfig, Option<TickSource>)> {
        let fill_model = self.fill_model.unwrap_or_default();
        if fill_model == FillModel::L2 && self.ticks.is_none() {
            bail!(
                "--fill-model l2 needs --ticks <FILE|DIR> (NDJSON or a Parquet tick store, see ADR 0030)"
            );
        }
        let ticks = match self.ticks.as_deref() {
            Some(path) if path.is_dir() => Some(TickSource::Parquet(
                ParquetTickStore::open(path)
                    .with_context(|| format!("reading --ticks store {}", path.display()))?,
            )),
            Some(path) => Some(TickSource::Ndjson(
                tantra_runtime_engine::runtime::ticks_file::load_ticks_ndjson(path)?,
            )),
            None => None,
        };
        let execution = ExecutionConfig {
            fill_model,
            ..ExecutionConfig::default()
        };
        Ok((execution, ticks))
    }
}

/// Top-level pure-Rust configuration for launching the `tantra-ya-api-rest` server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeConfig {
    /// Market data directory (Lakehouse v3 CAS/views root, `catalog/` tree, or flat `SYMBOL.EXCHANGE.parquet` files).
    pub data_dir: PathBuf,
    /// Socket address to bind (default `127.0.0.1:8000`; `127.0.0.1:0` binds an ephemeral port).
    pub addr: SocketAddr,
    /// Explicit override permitting unauthenticated non-loopback binds (default `false`).
    pub allow_insecure_bind: bool,
    /// Explicit CORS origins allowed to read the API (empty = CORS disabled).
    pub cors_origins: Vec<String>,
    /// Initial operator trading state enforced by write routes.
    pub trading_state: TradingState,
    /// Run store, worker pool, and retention settings.
    pub runs: ServeRunsConfig,
    /// Authentication settings.
    pub auth: ServeAuthConfig,
    /// Live bar ingest settings.
    pub ingest: ServeIngestConfig,
    /// Pre-trade risk limit file settings.
    pub risk: ServeRiskConfig,
    /// Regulatory audit trail settings.
    pub audit: ServeAuditConfig,
    /// Order placement (approval queue) settings.
    pub orders: ServeOrdersConfig,
    /// Backtest fill model and tick store settings.
    pub fill: ServeFillConfig,
    /// Request admission, timeout, rate-limit and compute-slot limits.
    pub limits: crate::limits::RequestLimits,
    /// Library MCP subprocess, jobs file and regime instrument settings.
    pub extras: ServeExtrasConfig,
    /// Outbound HTTP egress binding and IP verification settings (Plan 0028 Phase D4).
    pub egress: EgressServeConfig,
    /// Single-session broker lease settings (Plan 0028 Phase D4).
    pub lease: LeaseServeConfig,
    /// Opt-in live broker execution configuration (gap 0053).
    pub live: ServeLiveConfig,
    /// OpenTelemetry / OTLP export settings (`server.telemetry`, gap 0074).
    pub telemetry: ServeTelemetryConfig,
}

/// OpenTelemetry / OTLP export configuration (`server.telemetry` in `tantra.jsonc`, gap 0074).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServeTelemetryConfig {
    /// Optional OTLP collector endpoint (`http://...` or `https://...`).
    pub otlp_endpoint: Option<String>,
    /// Optional OpenTelemetry service name.
    pub service_name: Option<String>,
}

/// Supported live broker adapters for `server.live` configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveBrokerKind {
    /// Zerodha Kite Connect v3.
    Zerodha,
    /// Upstox v2.
    Upstox,
    /// Angel One SmartAPI 2.0.
    AngelOne,
}

/// One account entry in [`ServeLiveConfig`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveAccountServeConfig {
    /// Account identifier; matches `OrderRequest::client_id`.
    pub account: String,
    /// Broker adapter to connect.
    pub broker: LiveBrokerKind,
    /// Product for orders of this account.
    pub product: tantra_exec_core::Product,
    /// Opening cash in INR (`Decimal`, non-negative).
    pub opening_cash: rust_decimal::Decimal,
}

/// Opt-in live execution configuration (`server.live` in `tantra.jsonc`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeLiveConfig {
    /// Whether live execution is enabled (default `false`).
    pub enabled: bool,
    /// Configured live accounts.
    pub accounts: Vec<LiveAccountServeConfig>,
    /// Policy for existing non-zero broker holdings at startup.
    pub existing_holdings_policy: tantra_runtime_engine::actors::ExistingHoldingsPolicy,
    /// Periodic holdings comparison interval (`None` disables; default `Some(60s)`).
    pub holdings_check_interval: Option<Duration>,
}

impl Default for ServeLiveConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            accounts: Vec::new(),
            existing_holdings_policy: tantra_runtime_engine::actors::ExistingHoldingsPolicy::Refuse,
            holdings_check_interval: Some(Duration::from_secs(60)),
        }
    }
}

/// Outbound HTTP egress binding and IP verification settings (Plan 0028 Phase D4).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EgressServeConfig {
    /// Optional local interface IP to bind outbound broker HTTP requests to.
    pub bind_addr: Option<IpAddr>,
    /// Optional outbound HTTP/HTTPS/SOCKS proxy URL (redacted in `Debug`).
    pub proxy_url: Option<tantra_core::SecretString>,
    /// Hostnames or CIDR suffixes that bypass `proxy_url`.
    pub no_proxy: Vec<String>,
    /// Allowlisted public egress IP addresses verified at startup when `live_egress_check` is true.
    pub allowed_egress_ips: Vec<IpAddr>,
    /// When true, verify outbound egress IP against `allowed_egress_ips` at startup (fail-closed).
    pub live_egress_check: bool,
    /// Optional IP-echo endpoint URL overriding the default (`https://api.ipify.org`).
    pub egress_check_url: Option<String>,
}

/// Single-session broker lease settings (Plan 0028 Phase D4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseServeConfig {
    /// Broker identifier (both `broker` and `api_key_id` must be set to enable leasing).
    pub broker: Option<String>,
    /// Non-secret API key identifier.
    pub api_key_id: Option<String>,
    /// Optional holder identifier for this runtime instance (defaults to a generated UUID).
    pub holder_id: Option<String>,
    /// Lease TTL in seconds (default: `30`).
    pub ttl_secs: u64,
}

impl Default for LeaseServeConfig {
    fn default() -> Self {
        Self {
            broker: None,
            api_key_id: None,
            holder_id: None,
            ttl_secs: 30,
        }
    }
}

/// Registered optional settings that were once read straight from the environment:
/// `TANTRA_LIBRARY_MCP_CMD`/`_ARGS`/`TANTRA_LIBRARY_DATA_ROOT`, `TANTRA_JOBS_PATH`,
/// `TANTRA_REGIME_INSTRUMENT`, and `TANTRA_DECISION_AUDIT_DB`. Filled by `serve_config::resolve`.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct ServeExtrasConfig {
    /// Library MCP command; the subprocess is spawned only when set and non-blank.
    pub library_mcp_cmd: Option<String>,
    /// Library MCP arguments.
    pub library_mcp_args: Vec<String>,
    /// Library data root passed to the child.
    pub library_data_root: Option<PathBuf>,
    /// File job registry path (used when no database is configured).
    pub jobs_path: Option<PathBuf>,
    /// Instrument the chat snapshot tool derives its regime from.
    pub regime_instrument: Option<String>,
    /// SQLite decision-audit database path or URL (`TANTRA_DECISION_AUDIT_DB`).
    pub decision_audit_db: Option<String>,
}

impl std::fmt::Debug for ServeExtrasConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeExtrasConfig")
            .field("library_mcp_cmd", &self.library_mcp_cmd)
            .field(
                "library_mcp_args",
                &format_args!("<{} args>", self.library_mcp_args.len()),
            )
            .field("library_data_root", &self.library_data_root)
            .field("jobs_path", &self.jobs_path)
            .field("regime_instrument", &self.regime_instrument)
            .field(
                "decision_audit_db",
                &self.decision_audit_db.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl ServeConfig {
    /// Creates a [`ServeConfig`] rooted at `data_dir` with canonical defaults (`127.0.0.1:8000`,
    /// fail-closed non-loopback bind, `TradingState::Active`, CORS off).
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8000),
            allow_insecure_bind: false,
            cors_origins: Vec::new(),
            trading_state: TradingState::Active,
            runs: ServeRunsConfig::default(),
            auth: ServeAuthConfig::default(),
            ingest: ServeIngestConfig::default(),
            risk: ServeRiskConfig::default(),
            audit: ServeAuditConfig::default(),
            orders: ServeOrdersConfig::default(),
            fill: ServeFillConfig::default(),
            limits: crate::limits::RequestLimits::default(),
            extras: ServeExtrasConfig::default(),
            egress: EgressServeConfig::default(),
            lease: LeaseServeConfig::default(),
            live: ServeLiveConfig::default(),
            telemetry: ServeTelemetryConfig::default(),
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RiskFile {
    #[serde(default)]
    risk: tantra_risk::RiskLimits,
}

/// Reads and validates a `--risk-config` TOML file. Errors carry the path and name the field.
pub fn load_risk_limits(path: &Path) -> Result<tantra_risk::RiskLimits> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("reading --risk-config {}", path.display()))?;
    let file: RiskFile = toml::from_str(&text)
        .with_context(|| format!("parsing --risk-config {}", path.display()))?;
    anyhow::ensure!(
        file.risk.is_valid(),
        "invalid [risk] in --risk-config {}: check max_notional_per_order, order_rate_limit, \
         price_collar_bps, and freeze_limits",
        path.display()
    );
    Ok(file.risk)
}

fn clamp_usize(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// Summary returned when a bootstrapped server finishes shutting down.
#[derive(Debug, Clone)]
pub struct ServeOutcome {
    /// Actual bound socket address.
    pub bound_addr: SocketAddr,
    /// Security warning emitted when an unauthenticated non-loopback bind was explicitly allowed.
    pub non_loopback_warning: Option<String>,
    /// Final bar-ingest drain report when `bar_ingest` was enabled.
    pub bar_ingest: Option<BarPumpReport>,
    /// Final run-service graceful shutdown report.
    pub runs_shutdown: Option<ShutdownReport>,
    /// Why live execution did not stop cleanly, when it was configured and did not.
    pub live_shutdown_error: Option<String>,
}

/// Handle exposing actor mailboxes of a running [`LiveExecution`] attached to [`PreparedServer`].
///
/// Holds only channel senders so retaining a clone never delays actor or audit-sink teardown.
#[derive(Clone, Debug)]
pub struct LiveExecutionHandle {
    market_data_tx: tokio::sync::mpsc::Sender<tantra_runtime_engine::actors::MarketDataMsg>,
    risk_tx: tokio::sync::mpsc::Sender<tantra_runtime_engine::actors::RiskMsg>,
    execution_tx: tokio::sync::mpsc::Sender<tantra_runtime_engine::actors::ExecutionMsg>,
}

impl LiveExecutionHandle {
    /// Sender of the market-data actor (subscribe instruments and inject live ticks or bars).
    pub fn market_data_sender(
        &self,
    ) -> &tokio::sync::mpsc::Sender<tantra_runtime_engine::actors::MarketDataMsg> {
        &self.market_data_tx
    }

    /// Sender of the risk actor (evaluate orders, record fills, halt/resume).
    pub fn risk_sender(
        &self,
    ) -> &tokio::sync::mpsc::Sender<tantra_runtime_engine::actors::RiskMsg> {
        &self.risk_tx
    }

    /// Sender of the execution actor.
    pub fn execution_sender(
        &self,
    ) -> &tokio::sync::mpsc::Sender<tantra_runtime_engine::actors::ExecutionMsg> {
        &self.execution_tx
    }

    /// Cancel an order by broker order ID through the execution actor.
    pub async fn cancel_order(
        &self,
        order_id: impl Into<String>,
        algo_id: impl Into<String>,
    ) -> std::result::Result<(), tantra_exec_core::BrokerError> {
        let (reply_to, rx) = tokio::sync::oneshot::channel();
        self.execution_tx
            .send(tantra_runtime_engine::actors::ExecutionMsg::CancelOrder {
                order_id: order_id.into(),
                algo_id: algo_id.into(),
                reply_to,
            })
            .await
            .map_err(|_| {
                tantra_exec_core::BrokerError::Transport("execution actor stopped".into())
            })?;
        rx.await.map_err(|_| {
            tantra_exec_core::BrokerError::Transport("execution actor dropped the cancel".into())
        })?
    }
}

type StartedLive = (
    LiveExecution,
    Option<Arc<tantra_exec_audit::JournalAuditSink>>,
);

/// Starts live execution on the server's shared risk engine.
type LiveStarter = Box<
    dyn FnOnce(SharedRiskEngine) -> BoxFuture<'static, Result<StartedLive, LiveStartError>> + Send,
>;

/// Live execution to run beside the REST server.
struct LiveServe {
    start: LiveStarter,
    shutdown_timeout: Duration,
    on_started: Option<Box<dyn FnOnce(LiveExecutionHandle) + Send>>,
}

/// Validated, pre-loaded server state ready to bind and serve.
pub struct PreparedServer {
    addr: SocketAddr,
    auth_enabled: bool,
    allow_insecure_bind: bool,
    bar_ingest: bool,
    bar_ingest_capacity: usize,
    api_config: ApiConfig,
    token_store: Option<FileTokenStore>,
    state: AppState,
    live: Option<LiveServe>,
}

/// Validates `config` and loads market data, risk limits, ticks, and run stores before any
/// network socket is bound. The database, if any, comes from `TANTRA_DATABASE_URL`.
pub async fn prepare_server(config: &ServeConfig) -> Result<PreparedServer> {
    let env = crate::serve_config::ServeEnv::from_env()?;
    // A hand-built `ServeConfig::new` (tantra-ui) has not been through `resolve`; fold the
    // environment in for the bind override and decision-audit store. Removed once tantra-ui
    // uses `resolve` (gap 0026).
    let folded;
    let needs_fold = (!config.allow_insecure_bind && env.allow_insecure_bind == Some(true))
        || (config.extras.decision_audit_db.is_none() && env.decision_audit_db.is_some());
    let config = if needs_fold {
        let mut c = config.clone();
        if !c.allow_insecure_bind && env.allow_insecure_bind == Some(true) {
            c.allow_insecure_bind = true;
        }
        if c.extras.decision_audit_db.is_none() {
            c.extras.decision_audit_db = env.decision_audit_db.clone();
        }
        folded = c;
        &folded
    } else {
        config
    };
    let database = match env.database_url {
        Some(url) => Some(
            tantra_runtime_persistence::Database::connect(url.expose_secret())
                .await
                .context("connecting to TANTRA_DATABASE_URL")?,
        ),
        None => None,
    };
    prepare_server_with_database(config, database).await
}

/// [`prepare_server`] with an injected database; the environment is not consulted for one.
pub async fn prepare_server_with_database(
    config: &ServeConfig,
    database: Option<tantra_runtime_persistence::Database>,
) -> Result<PreparedServer> {
    validate_bind_security(
        config.addr,
        config.auth.is_enabled(),
        config.allow_insecure_bind,
    )?;

    config.runs.validate()?;
    config.ingest.validate()?;
    config.orders.validate()?;
    let (execution, ticks) = config.fill.resolve()?;
    let risk_limits = match &config.risk.risk_config {
        Some(path) => load_risk_limits(path)?,
        // No --risk-config: start Permissive; after the lakehouse reference data loads below,
        // the gate is upgraded to fail-closed when price bands exist. A risk file is honoured
        // as written; omitting `strictness` there means `fail_closed`.
        None => tantra_risk::RiskLimits {
            strictness: tantra_risk::RiskStrictness::Permissive,
            ..tantra_risk::RiskLimits::default()
        },
    };
    let mut api_config = ApiConfig::default()
        .with_cors_origins(&config.cors_origins)
        .map_err(|e| anyhow::anyhow!(e))
        .context("invalid --cors-origin (cors)")?;
    api_config.allow_insecure_bind = config.allow_insecure_bind;
    api_config.limits = config.limits;

    let token_store = if let Some(tokens_file) = &config.auth.tokens_file {
        let store =
            FileTokenStore::new(tokens_file.clone()).map_err(|e| StartupError::TokenFileLoad {
                path: tokens_file.clone(),
                reason: e.to_string(),
            })?;
        api_config.auth.tokens_file = Some(tokens_file.clone());
        if let Some(audit_log_file) = &config.auth.audit_log_file {
            api_config.auth.audit_log_path = Some(audit_log_file.clone());
        } else {
            api_config.auth.audit_log_path = Some(config.runs.journals_dir.join("audit.log"));
        }
        Some(store)
    } else {
        None
    };

    if config.auth.jwt_secret.is_some() || config.auth.jwt_rsa_key.is_some() {
        let rsa_pem = if let Some(path) = &config.auth.jwt_rsa_key {
            Some(
                std::fs::read_to_string(path)
                    .with_context(|| format!("reading RSA key {}", path.display()))?,
            )
        } else {
            None
        };
        api_config.auth.jwt_config = Some(JwtConfig {
            hmac_secret: config
                .auth
                .jwt_secret
                .as_ref()
                .map(|s| s.as_bytes().to_vec()),
            rsa_public_key: rsa_pem,
            issuer: config.auth.jwt_issuer.clone(),
            audience: config.auth.jwt_audience.clone(),
        });
    }

    let state = if AppState::has_lakehouse_v3(&config.data_dir) {
        AppState::from_lakehouse_v3(&config.data_dir, None).map_err(anyhow::Error::from)
    } else if AppState::has_catalog(&config.data_dir) {
        AppState::from_catalog_dir(&config.data_dir).map_err(anyhow::Error::from)
    } else {
        AppState::from_parquet_dir(&config.data_dir).map_err(anyhow::Error::from)
    };
    let mut state = state
        .with_context(|| format!("loading data directory {}", config.data_dir.display()))?
        .with_trading_state(to_api_trading_state(config.trading_state.clone()))
        .with_risk_limits(risk_limits)
        .with_execution(execution)
        .with_compute_slots(config.limits.compute_slots);

    // Live reference data (tantra-runtime gap 0039): fill price bands and freeze limits, and
    // upgrade a defaulted gate to fail-closed when bands exist.
    match state
        .load_risk_reference(crate::risk_reference::trade_date_ist(chrono::Utc::now()))
        .await
    {
        Ok(Some(report)) => {
            tracing::info!(?report, "loaded risk reference data");
            if config.risk.risk_config.is_none() {
                if report.bands_loaded > 0 {
                    state.risk_engine.with(|e| {
                        let mut limits = e.limits().clone();
                        limits.strictness = tantra_risk::RiskStrictness::FailClosed;
                        limits.max_reference_age_ms =
                            Some(crate::risk_reference::DEFAULT_MAX_REFERENCE_AGE_MS);
                        e.set_limits(limits);
                    });
                } else {
                    tracing::warn!(
                        "no price-band data under the lakehouse root: the REST risk gate runs \
                         Permissive; ingest bands with `tantra-data ingest-price-bands` \
                         (tantra-runtime gap 0039)"
                    );
                }
            }
        }
        Ok(None) => {}
        Err(err) => tracing::warn!(error = %err, "loading risk reference data failed"),
    }

    if let Some(ticks) = ticks {
        let reader: Arc<dyn tantra_runtime_engine::runtime::market_feed::ports::TickReader> =
            match ticks {
                TickSource::Ndjson(reader) => Arc::new(reader),
                TickSource::Parquet(store) => Arc::new(store),
            };
        state = state.with_tick_reader(reader);
    }

    // Opt-in: the library MCP subprocess is spawned only when TANTRA_LIBRARY_MCP_CMD is set,
    // sharing the state's lakehouse root with the strategy runner.
    if config
        .extras
        .library_mcp_cmd
        .as_ref()
        .is_some_and(|c| !c.trim().is_empty())
    {
        let cfg =
            tantra_runtime_engine::runtime::library_client::LibraryClientConfig::from_settings(
                config.extras.library_mcp_cmd.clone(),
                config.extras.library_mcp_args.clone(),
                config.extras.library_data_root.clone(),
                state.lakehouse_root(),
            );
        state = state.with_library_client(
            tantra_runtime_engine::runtime::library_client::LibraryMcpClient::spawn(cfg),
        );
    }

    let state = state
        .with_profiles_dir(&config.runs.profiles_dir)
        .with_portfolios_dir(&config.runs.portfolios_dir)
        .with_dossiers_dir(&config.runs.dossiers_dir);
    let state = match config.orders.approval_queue_size {
        Some(n) => state.with_approval_queue(n),
        None => state,
    };
    let state = match config.orders.approval_ttl {
        Some(ttl) => state.with_approval_ttl(ttl),
        None => state,
    };
    let state = match config.orders.order_retention {
        Some(d) => state.with_order_ledger_retention(
            chrono::Duration::from_std(d).context("order retention is out of range")?,
        ),
        None => state,
    };
    // Block/bulk-deal projections back `GET /block-deals` and the chat
    // adapter's `block_deals` tool from `{data_dir}/catalog/block_deals` (T7.2/T7.3).
    let mut state = state.with_block_deals(&config.data_dir);
    // Sector classifications for the concentration reads: sync parquet I/O, so off the runtime.
    // Absent or unreadable data keeps the empty set (everything reports as unclassified).
    let classifications_dir = config.data_dir.clone();
    match tokio::task::spawn_blocking(move || {
        tantra_market_store::ClassificationsProjectionReader::open(&classifications_dir)
    })
    .await
    {
        Ok(Ok(reader)) => {
            tracing::info!(
                rows = reader.rows().len(),
                "loaded instrument classifications"
            );
            state = state.with_classifications(reader);
        }
        Ok(Err(err)) => {
            tracing::warn!(error = %err, "instrument classifications unavailable; using none");
        }
        Err(err) => tracing::warn!(error = %err, "classifications load task failed; using none"),
    }
    let universes_dir = config.data_dir.clone();
    match tokio::task::spawn_blocking(move || {
        tantra_market_store::IndexMembershipProjectionReader::open(&universes_dir)
    })
    .await
    {
        Ok(Ok(reader)) => {
            tracing::info!(
                rows = reader.rows().len(),
                "loaded index membership projections"
            );
            state = state.with_universes(reader);
        }
        Ok(Err(err)) => {
            tracing::warn!(error = %err, "index membership projections unavailable; using none");
        }
        Err(err) => {
            tracing::warn!(error = %err, "index membership load task failed; using none");
        }
    }
    if let Some(journal) = &config.runs.operator_journal {
        state = state.with_operator_journal(journal);
    }
    if let Some(dir) = &config.audit.journal_dir {
        state = state.with_audit_journal_dir(dir);
    }
    let mut state = state
        .with_journals_dir(&config.runs.journals_dir, config.runs.service_config())
        .map_err(|e| anyhow::anyhow!("{}", e.message))
        .with_context(|| {
            format!(
                "opening journals directory {}",
                config.runs.journals_dir.display()
            )
        })?;

    // Chat session persistence (docs/gaps/0006): when a database is
    // configured, run embedded migrations (agent_chat tables), and attach
    // the handle so `ChatRuntime::from_env` uses `SqlxSessionStore`. A database
    // that cannot connect or migrate fails boot loudly rather than silently
    // falling back to the in-memory store. (`connect_and_migrate` returns only
    // the applied/rolled-back version list, so connect and `migrate` are driven
    // separately to keep the `Database` handle itself.)
    if let Some(db) = database {
        tantra_runtime_persistence::migrate(&db)
            .await
            .context("migrating the database")?;
        // Per-caller portfolios move to normalized SQL tables when a database is configured
        // (docs/gaps/0040 item 2); otherwise the file store from `with_portfolios_dir` stays.
        let risk_snapshots = tantra_runtime_persistence::RiskSnapshotStore::new(&db);
        // One-way, idempotent import of existing file-backed portfolios (gap 0043 item 2);
        // existing SQL rows win and the files stay in place.
        let sql_portfolios = tantra_runtime_persistence::SqlxPortfolioStore::new(&db);
        let imported = crate::FilePortfolioStore::new(&config.runs.portfolios_dir)
            .import_into(&sql_portfolios, chrono::Utc::now())
            .await
            .context("importing file portfolios into the database")?;
        if imported != crate::PortfolioImportReport::default() {
            tracing::info!(?imported, "file portfolios imported into the database");
        }
        let journal: Arc<dyn tantra_runtime_persistence::TradeJournalRepository> =
            Arc::new(tantra_runtime_persistence::SqlxTradeJournalStore::new(&db));
        let paper_fills: Arc<dyn tantra_runtime_persistence::PaperFillRepository> =
            Arc::new(tantra_runtime_persistence::SqlxPaperFillStore::new(&db));
        let replayed = state
            .replay_paper_fills(paper_fills.as_ref())
            .await
            .context("replaying saved paper fills")?;
        tracing::info!(replayed, "paper fills replayed into the shared ledger");
        state = state
            .with_journal_repository(Arc::clone(&journal))
            .with_paper_fill_writer(crate::paper_fill_writer::PaperFillWriter::spawn(
                paper_fills,
            ))
            .with_trade_journal_writer(crate::trade_journal_writer::TradeJournalWriter::spawn(
                journal,
            ))
            .with_portfolio_repository(Arc::new(
                tantra_runtime_persistence::SqlxPortfolioStore::new(&db),
            ))
            .with_dossier_repository(Arc::new(tantra_runtime_persistence::SqlxDossierStore::new(
                &db,
            )))
            .with_risk_snapshots(risk_snapshots)
            .with_order_ledger_store(Arc::new(
                tantra_runtime_persistence::SqlxOrderLedgerStore::new(&db),
            ))
            .with_trading_state_events(Arc::new(
                tantra_runtime_persistence::SqlxTradingStateEventStore::new(&db),
            ))
            .with_database(db.clone());
        // The event cursor is read before the restore: events up to it are part of the
        // snapshot and are never replayed; one written during the restore is applied on the
        // first tick (applying a state already in force changes nothing).
        crate::trading_state::init_trading_state_cursor(&state)
            .await
            .context("reading the trading-state event cursor")?;
        // Restore the shared risk gate (ADR 0008): limits and the configured trading state
        // are already set, so the restore can only tighten. A corrupt snapshot fails boot
        // (fail closed).
        let scope = state
            .restore_risk_snapshot(chrono::Utc::now())
            .await
            .context("restoring persisted risk gate state")?;
        tracing::info!(?scope, "restored persisted risk gate state");
        // The REST `ExecGateway` is always the in-process paper exchange (live execution runs
        // beside it on its own gateway), so a restart loses every working paper order.
        let restored = crate::order_persistence::restore_order_ledger(&state, true)
            .await
            .context("restoring persisted order ledger")?;
        tracing::info!(restored, "restored persisted order ledger");
        // Durable approval queue (gap 0021): pending items live in the store, so a restart
        // only has to prove they still decode. A corrupt row fails boot (fail closed).
        if config.orders.approval_queue_size.is_some() {
            let store = Arc::new(tantra_runtime_persistence::ApprovalStore::new(&db));
            let pending = tantra_runtime_persistence::ApprovalRepository::list_pending(&*store)
                .await
                .context("reading pending approvals")?;
            for row in &pending {
                crate::approvals::validate_stored(row)
                    .with_context(|| format!("stored approval {} does not decode", row.queue_id))?;
            }
            tracing::info!(pending = pending.len(), "restored pending approvals");
            state = state.with_approval_store(store);
        }
    } else {
        tracing::info!("order ledger is in memory only (no TANTRA_DATABASE_URL)");
    }

    // The tool runtime (chat tools + MCP server) is LLM-independent and always built so
    // `/api/v2/mcp` works without a provider (gap 0045 item 1). Price-alert tools write the
    // caller's profile document, so the profiles store must already be configured.
    let decision_audit_reader: Option<Arc<dyn tantra_agent_replay::DecisionAuditReader>> =
        match config.extras.decision_audit_db.as_deref() {
            Some(raw) => {
                let url = crate::trader_loop::normalize_sqlite_url(raw);
                let store = tantra_agent_replay::SqliteDecisionAuditStore::connect(&url)
                    .await
                    .context("connecting to TANTRA_DECISION_AUDIT_DB")?;
                Some(Arc::new(store))
            }
            None => None,
        };
    let profiles = state
        .profiles
        .clone()
        .context("profiles store must be configured before the tool runtime")?;
    let tools = Arc::new(
        crate::ToolRuntime::from_parts_with_clock(
            state.instruments.clone(),
            state.bars.clone(),
            state.quotes.clone(),
            state.depth.clone(),
            state.risk_engine.clone(),
            profiles,
            state.shared_ledger.clone(),
            &config.data_dir,
            state.portfolios.clone(),
            state.database.as_deref(),
            Arc::clone(&state.clock),
            crate::tool_runtime::ToolRuntimeSettings {
                regime_instrument: config.extras.regime_instrument.clone(),
                jobs_path: config.extras.jobs_path.clone(),
                decision_audit_reader,
                intraday_chain_reader: state
                    .intraday_chain_readers()
                    .into_iter()
                    .next()
                    .map(|(_, r)| r),
                futures_oi_reader: state.futures_oi_reader().cloned(),
            },
        )
        .context("configuring tool runtime")?,
    );
    state = state.with_tool_runtime(Arc::clone(&tools));
    // `GET /ws/chat` only comes up when a `tantra.jsonc` LLM provider config is found
    // (see tantra-agent/docs/design/provider-config.md); otherwise `AppState.chat`
    // stays `None` and the route answers a clear "not configured" error instead of panicking.
    if let Some(chat) =
        crate::chat::ChatRuntime::from_config_with_tools(tools, state.database.clone())
            .context("configuring chat agent")?
    {
        state = state.with_chat_agent(chat);
    }

    if config.egress.live_egress_check {
        let egress_cfg = tantra_core::EgressConfig {
            bind_addr: config.egress.bind_addr,
            proxy_url: config.egress.proxy_url.clone(),
            no_proxy: config.egress.no_proxy.clone(),
        };
        let client =
            tantra_exec_auth::build_http_client(&egress_cfg, std::time::Duration::from_secs(5))
                .map_err(|e| anyhow::anyhow!("invalid egress config: {e}"))?;
        let url = config
            .egress
            .egress_check_url
            .as_deref()
            .unwrap_or("https://api.ipify.org");
        let check = tantra_exec_auth::HttpEgressCheck::with_endpoint(client, url);
        tantra_exec_auth::verify_live_egress(&check, &config.egress.allowed_egress_ips)
            .await
            .map_err(|e| anyhow::anyhow!("live egress IP verification failed: {e}"))?;
    }

    if let (Some(broker), Some(api_key_id)) = (
        config.lease.broker.as_deref(),
        config.lease.api_key_id.as_deref(),
    ) {
        let db = state
            .database
            .as_ref()
            .context("session lease requires a configured database")?;
        let key = tantra_core::SessionKey::try_new(broker, api_key_id)
            .map_err(|e| anyhow::anyhow!("invalid session lease key: {e}"))?;
        let holder_str = config
            .lease
            .holder_id
            .clone()
            .unwrap_or_else(|| format!("tantra-runtime-{}", uuid::Uuid::new_v4()));
        let holder = tantra_core::HolderId::try_new(holder_str.clone())
            .map_err(|e| anyhow::anyhow!("invalid session lease holder_id: {e}"))?;
        let ttl = std::time::Duration::from_secs(config.lease.ttl_secs.max(1));

        #[derive(Debug)]
        struct SystemCoreClock;
        impl tantra_core::Clock for SystemCoreClock {
            fn now(&self) -> chrono::DateTime<chrono::Utc> {
                chrono::Utc::now()
            }
        }

        let lease_store = Arc::new(tantra_runtime_persistence::SqlxSessionLease::new(
            db,
            Arc::new(SystemCoreClock),
            tokio::runtime::Handle::current(),
        ));
        match tantra_exec_auth::SessionGateway::acquire_and_start(lease_store, key, holder, ttl)
            .await
        {
            Ok(gw) => {
                let epoch = gw.current_grant().map(|g| g.epoch);
                let gw = Arc::new(gw);
                state = state.with_session_gateway(gw).with_session_status(
                    tantra_runtime_api::SessionStatusDto {
                        active: true,
                        holder: Some(holder_str),
                        epoch,
                        state: "active".to_string(),
                        ticker_state: "active".to_string(),
                        egress_ok: true,
                        held_by_other: false,
                    },
                );
            }
            Err(tantra_core::LeaseError::HeldByOther { holder: other, .. }) => {
                tracing::warn!(
                    other_holder = %other,
                    "broker session lease held by another runtime; starting in read-only order mode"
                );
                state = state.with_session_status(tantra_runtime_api::SessionStatusDto {
                    active: false,
                    holder: Some(other.to_string()),
                    epoch: None,
                    state: "held_by_other".to_string(),
                    ticker_state: "inactive".to_string(),
                    egress_ok: true,
                    held_by_other: true,
                });
            }
            Err(err) => {
                return Err(anyhow::anyhow!(
                    "failed to acquire broker session lease: {err}"
                ));
            }
        }
    }

    if let Some(ref endpoint) = config.telemetry.otlp_endpoint {
        tracing::warn!(
            otlp_endpoint = %endpoint,
            service_name = config
                .telemetry
                .service_name
                .as_deref()
                .unwrap_or("tantra-runtime"),
            gap = "0074",
            "server.telemetry.otlp_endpoint is configured, but OTLP trace export is not yet compiled in"
        );
    }

    let mut prepared = PreparedServer {
        addr: config.addr,
        auth_enabled: config.auth.is_enabled(),
        allow_insecure_bind: config.allow_insecure_bind,
        bar_ingest: config.ingest.bar_ingest,
        bar_ingest_capacity: clamp_usize(config.ingest.bar_ingest_capacity),
        api_config,
        token_store,
        state,
        live: None,
    };
    if config.live.enabled {
        let db = prepared
            .state
            .database
            .as_deref()
            .cloned()
            .context("live execution needs a database (TANTRA_DATABASE_URL)")?;
        let live_cfg = build_live_execution_config(&config.live, db).await?;
        prepared = prepared.with_live_execution(
            || Some(ServerIdleStrategy),
            move |_| live_cfg,
            Duration::from_secs(config.runs.shutdown_grace_secs.max(5)),
        )?;
    }
    Ok(prepared)
}

struct ServerIdleStrategy;

#[async_trait::async_trait]
impl Strategy for ServerIdleStrategy {
    fn name(&self) -> &str {
        "idle"
    }

    fn algo_id(&self) -> &str {
        "SERVER-LIVE"
    }

    async fn on_tick(&mut self, _tick: &tantra_core::Tick) -> Vec<tantra_core::OrderRequest> {
        Vec::new()
    }
}

fn resolve_secret_from_lookup(
    var_name: &str,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<tantra_core::SecretString> {
    let file_var = format!("{var_name}_FILE");
    if let Some(path) = lookup(&file_var).filter(|v| !v.trim().is_empty()) {
        let raw = std::fs::read_to_string(path.trim())
            .with_context(|| format!("reading credential file named by {file_var}"))?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            bail!("credential file named by {file_var} is empty");
        }
        return Ok(tantra_core::SecretString::new(trimmed.to_string()));
    }
    if let Some(val) = lookup(var_name).filter(|v| !v.trim().is_empty()) {
        return Ok(tantra_core::SecretString::new(val.trim().to_string()));
    }
    bail!("missing required credential {var_name} (or {file_var})");
}

/// Builds a [`LiveExecutionConfig`] from [`ServeLiveConfig`] using process environment
/// credentials (`TANTRA_{BROKER}_{FIELD}_FILE` > `TANTRA_{BROKER}_{FIELD}`).
pub async fn build_live_execution_config(
    live: &ServeLiveConfig,
    db: tantra_runtime_persistence::Database,
) -> Result<LiveExecutionConfig> {
    build_live_execution_config_with(live, db, &|k| std::env::var(k).ok()).await
}

/// Builds a [`LiveExecutionConfig`] from [`ServeLiveConfig`] using a custom credential lookup
/// function (useful for deterministic offline testing).
pub async fn build_live_execution_config_with(
    live: &ServeLiveConfig,
    db: tantra_runtime_persistence::Database,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<LiveExecutionConfig> {
    if live.accounts.is_empty() {
        bail!("live execution is enabled but server.live.accounts is empty");
    }

    let mut accounts = Vec::with_capacity(live.accounts.len());
    for acct in &live.accounts {
        if acct.account.trim().is_empty() {
            bail!("live execution account name must not be empty");
        }
        if acct.opening_cash < rust_decimal::Decimal::ZERO {
            bail!(
                "live execution account {:?} opening_cash must be non-negative",
                acct.account
            );
        }

        let (executor, stream, cost): (
            Arc<dyn tantra_exec_core::BrokerExecutor>,
            tantra_runtime_engine::actors::StreamFactory,
            tantra_exec_router::BrokerCostModel,
        ) = match acct.broker {
            LiveBrokerKind::Zerodha => {
                let api_key = resolve_secret_from_lookup("TANTRA_ZERODHA_API_KEY", lookup)?;
                let access_token =
                    resolve_secret_from_lookup("TANTRA_ZERODHA_ACCESS_TOKEN", lookup)?;
                let executor: Arc<dyn tantra_exec_core::BrokerExecutor> =
                    Arc::new(tantra_exec_zerodha::ZerodhaExecutor::new(
                        api_key.expose_secret(),
                        access_token.expose_secret(),
                    ));
                let api_key_s = api_key.clone();
                let access_token_s = access_token.clone();
                let stream: tantra_runtime_engine::actors::StreamFactory = Arc::new(move || {
                    let api_key_s = api_key_s.clone();
                    let access_token_s = access_token_s.clone();
                    Box::pin(async move {
                        let s = tantra_exec_zerodha::spawn_order_updates(
                            api_key_s.expose_secret(),
                            access_token_s.expose_secret(),
                        )
                        .await?;
                        Ok(Box::new(s) as Box<dyn tantra_exec_core::ExecutionStream>)
                    })
                });
                (
                    executor,
                    stream,
                    tantra_exec_router::BrokerCostModel::ZeroDelivery {
                        intraday_bps: rust_decimal::Decimal::from(3),
                    },
                )
            }
            LiveBrokerKind::Upstox => {
                let api_key = resolve_secret_from_lookup("TANTRA_UPSTOX_API_KEY", lookup)?;
                let access_token =
                    resolve_secret_from_lookup("TANTRA_UPSTOX_ACCESS_TOKEN", lookup)?;
                let executor: Arc<dyn tantra_exec_core::BrokerExecutor> =
                    Arc::new(tantra_exec_upstox::UpstoxExecutor::new(
                        api_key.expose_secret(),
                        access_token.expose_secret(),
                    ));
                let access_token_s = access_token.clone();
                let stream: tantra_runtime_engine::actors::StreamFactory = Arc::new(move || {
                    let access_token_s = access_token_s.clone();
                    Box::pin(async move {
                        let s =
                            tantra_exec_upstox::spawn_order_updates(access_token_s.expose_secret())
                                .await?;
                        Ok(Box::new(s) as Box<dyn tantra_exec_core::ExecutionStream>)
                    })
                });
                (
                    executor,
                    stream,
                    tantra_exec_router::BrokerCostModel::ZeroDelivery {
                        intraday_bps: rust_decimal::Decimal::from(5),
                    },
                )
            }
            LiveBrokerKind::AngelOne => {
                let api_key = resolve_secret_from_lookup("TANTRA_ANGELONE_API_KEY", lookup)?;
                let client_code =
                    resolve_secret_from_lookup("TANTRA_ANGELONE_CLIENT_CODE", lookup)?;
                let password = resolve_secret_from_lookup("TANTRA_ANGELONE_PASSWORD", lookup)?;
                let totp_secret =
                    resolve_secret_from_lookup("TANTRA_ANGELONE_TOTP_SECRET", lookup)?;
                let identity = tantra_exec_auth::AngelOneNetworkIdentity::from_lookup(lookup)
                    .context("Angel One network identity (registered static IP / MAC)")?;
                let http = Arc::new(
                    tantra_exec_auth::ReqwestAuthHttpClient::new()
                        .context("building Angel One auth HTTP client")?,
                );
                let login = tantra_exec_auth::AngelOneSmartLogin::new(http, identity.clone());
                let creds = tantra_exec_auth::BrokerCredentials {
                    broker: "angelone".to_string(),
                    api_key: api_key.expose_secret().to_string(),
                    api_secret: tantra_core::SecretString::new(""),
                    user_id: client_code.expose_secret().to_string(),
                    password,
                    totp_seed: totp_secret,
                    tpin: tantra_core::SecretString::new(""),
                    redirect_uri: String::new(),
                };
                let tokens = tantra_exec_auth::LoginFlow::login(&login, &creds, chrono::Utc::now())
                    .await
                    .context("Angel One SmartAPI login failed")?;
                let executor: Arc<dyn tantra_exec_core::BrokerExecutor> =
                    Arc::new(tantra_exec_angelone::AngelOneExecutor::new(
                        client_code.expose_secret(),
                        api_key.expose_secret(),
                        &tokens,
                        identity,
                    ));
                let feed_token = tokens
                    .feed_token
                    .clone()
                    .unwrap_or_else(|| tokens.access_token.clone());
                let stream: tantra_runtime_engine::actors::StreamFactory = Arc::new(move || {
                    let feed_token_s = feed_token.clone();
                    Box::pin(async move {
                        let s = tantra_exec_angelone::ws::spawn_order_updates(
                            feed_token_s.expose_secret(),
                        )
                        .await?;
                        Ok(Box::new(s) as Box<dyn tantra_exec_core::ExecutionStream>)
                    })
                });
                (
                    executor,
                    stream,
                    tantra_exec_router::BrokerCostModel::ZeroDelivery {
                        intraday_bps: rust_decimal::Decimal::from(5),
                    },
                )
            }
        };

        accounts.push(tantra_runtime_engine::actors::LiveAccount {
            account: acct.account.clone(),
            executor,
            stream,
            route: crate::live_routing::resilient_route_builder(cost),
            product: acct.product,
            opening_cash: tantra_core::Money::inr(acct.opening_cash),
            metering: tantra_runtime_engine::actors::Metering::Preset,
        });
    }

    let mut cfg = LiveExecutionConfig::new(db, accounts, Arc::new(chrono::Utc::now));
    cfg.existing_holdings_policy = live.existing_holdings_policy;
    cfg.holdings_check_interval = live.holdings_check_interval;
    Ok(cfg)
}

/// How long shutdown waits for queued closed trades to be saved.
const TRADE_JOURNAL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

impl PreparedServer {
    /// Inspect the prepared [`AppState`] before serving.
    pub fn state(&self) -> &AppState {
        &self.state
    }

    /// Run live execution beside the REST server, on the same risk engine: a halt from either
    /// side stops both. Off unless this is called. It starts once the socket is bound and stops
    /// after serving has drained, within `shutdown_timeout`; a failed start fails the server.
    ///
    /// `configure` receives the server's database, so orders, fills and risk halts share it, and
    /// names the accounts. Brokers and credentials are the caller's; nothing is defaulted.
    /// When `config.audit_ledger` is left `None`, an [`tantra_runtime_persistence::AuditLedger`]
    /// over the server database is attached automatically, fanned out to a
    /// [`tantra_exec_audit::JournalAuditSink`] when `audit.journal_dir` is configured.
    ///
    /// # Errors
    /// When the server has no database (a trading halt would not survive a restart), or its risk
    /// gate is `Permissive` (orders lacking reference data would pass unchecked).
    pub fn with_live_execution<S, F>(
        mut self,
        strategy_factory: F,
        configure: impl FnOnce(tantra_runtime_persistence::Database) -> LiveExecutionConfig,
        shutdown_timeout: Duration,
    ) -> Result<Self>
    where
        S: Strategy + 'static,
        F: FnMut() -> Option<S> + Send + 'static,
    {
        let db = match &self.state.database {
            Some(db) if self.state.risk_persistence_enabled() => db.as_ref().clone(),
            _ => bail!("live execution needs a database (TANTRA_DATABASE_URL)"),
        };
        if self
            .state
            .risk_engine
            .read(|e| e.limits().strictness == RiskStrictness::Permissive)
        {
            bail!(
                "live execution refuses a permissive risk gate: ingest price bands or pass a \
                 fail-closed --risk-config"
            );
        }
        let mut config = configure(db.clone());
        if config.metrics.is_none() {
            config.metrics = Some(Arc::clone(self.state.metrics()));
        }
        let audit_journal_dir = self.state.audit_journal_dir.clone();
        self.live = Some(LiveServe {
            start: Box::new(move |risk| {
                Box::pin(async move {
                    let mut journal_sink: Option<Arc<tantra_exec_audit::JournalAuditSink>> = None;
                    if config.audit_ledger.is_none() {
                        let ledger = tantra_runtime_persistence::AuditLedger::from_database(db)
                            .await
                            .map_err(|e| LiveStartError::Migration(e.to_string()))?;
                        let ledger_sink: Arc<dyn tantra_exec_core::audit::AuditSink> =
                            Arc::new(ledger);
                        if let Some(dir) = audit_journal_dir {
                            let journal = tokio::task::spawn_blocking(move || {
                                tantra_exec_audit::AuditJournal::open(
                                    dir,
                                    tantra_exec_audit::SystemMeta::default(),
                                )
                            })
                            .await
                            .map_err(|e| {
                                LiveStartError::Migration(format!(
                                    "audit journal open task failed: {e}"
                                ))
                            })?
                            .map_err(|e| {
                                LiveStartError::Migration(format!("opening audit journal: {e}"))
                            })?;
                            let writer = tantra_exec_audit::AsyncAuditWriter::spawn(journal);
                            let js =
                                Arc::new(tantra_exec_audit::JournalAuditSink::from_writer(writer));
                            let fan_out = tantra_exec_core::audit::FanOutAuditSink::new(vec![
                                ledger_sink,
                                Arc::clone(&js) as Arc<dyn tantra_exec_core::audit::AuditSink>,
                            ]);
                            config.audit_ledger = Some(Arc::new(fan_out));
                            journal_sink = Some(js);
                        } else {
                            config.audit_ledger = Some(ledger_sink);
                        }
                    }
                    match LiveExecution::start(strategy_factory, risk, config).await {
                        Ok(live) => Ok((live, journal_sink)),
                        Err(e) => {
                            if let Some(js) = journal_sink {
                                let _ = tokio::task::spawn_blocking(move || drop(js)).await;
                            }
                            Err(e)
                        }
                    }
                })
            }),
            shutdown_timeout,
            on_started: None,
        });
        Ok(self)
    }

    /// Receives a [`LiveExecutionHandle`] once [`PreparedServer::with_live_execution`] has started
    /// the live actor pipeline inside [`PreparedServer::serve_with_shutdown`].
    pub fn with_live_execution_handle(
        mut self,
        on_started: impl FnOnce(LiveExecutionHandle) + Send + 'static,
    ) -> Self {
        if let Some(live) = &mut self.live {
            live.on_started = Some(Box::new(on_started));
        }
        self
    }

    /// The prepared server's router, for in-process embedding without a socket (the
    /// `tantra.client` `Client.inproc` transport in `tantra-ffi`, root design 0006 §6.8).
    ///
    /// Live execution is not started, bar ingest is not started and the run service is not drained on drop: call
    /// [`AppState::shutdown_runs`] on the returned state when the embedder closes. Closed trades
    /// are saved within moments of the fill; to wait for the last ones, also shut down
    /// [`AppState::trade_journal_writer`].
    pub fn into_router(self) -> (axum::Router, AppState) {
        if self.live.is_some() {
            tracing::error!("live execution is configured but never runs in an in-process router");
        }
        let router =
            crate::build_router_with_store(self.state.clone(), &self.api_config, self.token_store);
        (router, self.state)
    }

    /// Binds the configured address inside an active Tokio runtime, invokes `on_bound` with the
    /// bound [`SocketAddr`] and optional insecure-override warning, serves until `shutdown`
    /// resolves, and stops live execution, the bar pump and the run service cleanly.
    pub async fn serve_with_shutdown<F, S>(self, on_bound: F, shutdown: S) -> Result<ServeOutcome>
    where
        F: FnOnce(SocketAddr, Option<&str>) + Send,
        S: Future<Output = ()> + Send + 'static,
    {
        let Self {
            addr,
            auth_enabled,
            allow_insecure_bind,
            bar_ingest,
            bar_ingest_capacity,
            api_config,
            token_store: _,
            state,
            live,
        } = self;

        check_bind_security(addr, auth_enabled, allow_insecure_bind)?;
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .with_context(|| format!("binding {addr}"))?;
        let bound_addr = listener.local_addr()?;
        let warning = insecure_bind_override_warning(bound_addr, auth_enabled);
        // First, so that a failed start leaves nothing else running.
        let live = match live {
            Some(LiveServe {
                start,
                shutdown_timeout,
                on_started,
            }) => {
                let (live_exec, journal_sink) = start(state.risk_engine.clone())
                    .await
                    .context("starting live execution")?;
                if let Some(cb) = on_started {
                    cb(LiveExecutionHandle {
                        market_data_tx: live_exec.market_data_sender().clone(),
                        risk_tx: live_exec.risk_sender().clone(),
                        execution_tx: live_exec.execution_sender().clone(),
                    });
                }
                Some((live_exec, journal_sink, shutdown_timeout))
            }
            None => None,
        };
        let pump = bar_ingest.then(|| state.start_bar_ingest(bar_ingest_capacity));
        let snapshotter = state.risk_persistence_enabled().then(|| {
            crate::risk_persistence::spawn_risk_snapshotter(
                state.clone(),
                crate::risk_persistence::RISK_SNAPSHOT_INTERVAL,
            )
        });
        let order_writer = crate::order_persistence::spawn_order_ledger_writer(
            state.clone(),
            crate::order_persistence::ORDER_LEDGER_WRITE_INTERVAL,
        );
        let refresher = state.lakehouse_root().is_some().then(|| {
            crate::risk_reference::spawn_reference_refresher(
                state.clone(),
                crate::risk_reference::REFERENCE_REFRESH_INTERVAL,
            )
        });
        let retention = crate::retention::spawn_retention_task(
            state.clone(),
            crate::retention::RETENTION_INTERVAL,
        );
        let audit_maintenance = (state.database.is_some() || state.audit_journal_dir.is_some())
            .then(|| {
                crate::audit_maintenance::spawn_audit_maintenance_task(
                    state.clone(),
                    crate::audit_maintenance::AUDIT_MAINTENANCE_INTERVAL,
                )
            });
        on_bound(bound_addr, warning.as_deref());

        let served = crate::serve_with_config(listener, state.clone(), &api_config, shutdown)
            .await
            .context("serving");

        // Before the snapshotter stops, so a halt raised while stopping is saved.
        let mut live_shutdown_error = None;
        if let Some((live, journal_sink, timeout)) = live {
            if let Err(e) = live.shutdown(timeout).await {
                tracing::error!(error = %e, "live execution did not stop cleanly");
                live_shutdown_error = Some(e.to_string());
            }
            if let Some(js) = journal_sink {
                if let Err(e) = js.flush().await {
                    tracing::error!(error = %e, "flushing audit journal failed during shutdown");
                    if live_shutdown_error.is_none() {
                        live_shutdown_error = Some(e.to_string());
                    }
                }
                let _ = tokio::task::spawn_blocking(move || drop(js)).await;
            }
        }
        if let Some(refresher) = refresher {
            refresher.stop().await;
        }
        retention.stop().await;
        if let Some(audit_maintenance) = audit_maintenance {
            audit_maintenance.stop().await;
        }
        if let Some(snapshotter) = snapshotter {
            snapshotter.stop().await;
        }
        state.stop_bar_ingest();
        let pumped = match pump {
            Some(pump) => Some(pump.await),
            None => None,
        };
        // After the bar pump, whose bars can still fill paper orders, and even if it panicked.
        if let Some(writer) = &state.trade_journal_writer {
            writer.shutdown(TRADE_JOURNAL_SHUTDOWN_TIMEOUT).await;
        }
        if let Some(writer) = &state.paper_fill_writer {
            writer.shutdown(TRADE_JOURNAL_SHUTDOWN_TIMEOUT).await;
        }
        // Last, so its final pass also saves the fills the bar pump applied while draining.
        if let Some(writer) = order_writer {
            writer.stop().await;
        }
        let bar_report = pumped
            .transpose()
            .context("bar ingest pump task panicked")?;

        let runs_shutdown = tokio::task::spawn_blocking(move || state.shutdown_runs())
            .await
            .context("joining run-service shutdown")?;

        served?;
        Ok(ServeOutcome {
            bound_addr,
            non_loopback_warning: warning,
            bar_ingest: bar_report,
            runs_shutdown,
            live_shutdown_error,
        })
    }
}

/// The server start-up path shared by `tantra-runtime`, `tantra serve` and embedders.
pub struct ServerRuntime;

impl ServerRuntime {
    /// Prepares `config`, binds, prints `listening on http://<addr>` to stdout and serves until
    /// `shutdown` resolves. This is the one start-up sequence (prepare, then
    /// [`PreparedServer::serve_with_shutdown`]).
    pub async fn run<S>(config: ServeConfig, shutdown: S) -> Result<ServeOutcome>
    where
        S: Future<Output = ()> + Send + 'static,
    {
        // Refuse an insecure bind from the config alone, before any data is loaded.
        check_bind_security(
            config.addr,
            config.auth.is_enabled(),
            config.allow_insecure_bind,
        )?;
        prepare_server(&config)
            .await?
            .serve_with_shutdown(
                |addr, warning| {
                    if let Some(warning) = warning {
                        eprintln!("{warning}");
                    }
                    println!("listening on http://{addr}");
                    if let Err(e) = std::io::stdout().flush() {
                        tracing::warn!(error = %e, "flushing stdout failed");
                    }
                },
                shutdown,
            )
            .await
    }
}

/// Runs `tantra serve` synchronously to completion: starts a multi-threaded Tokio runtime and
/// calls [`ServerRuntime::run`], stopping cleanly on `SIGINT` (`Ctrl-C`) or `SIGTERM`.
pub fn run_server_blocking(config: &ServeConfig) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("starting the async runtime")?;

    let outcome = runtime.block_on(ServerRuntime::run(config.clone(), stop_signal()))?;

    if let Some(report) = outcome.bar_ingest {
        eprintln!("bar ingest: {} bars, {} errors", report.bars, report.errors);
    }
    if let Some(report) = outcome.runs_shutdown
        && report.cancelled_pending + report.cancelled_running > 0
    {
        eprintln!(
            "cancelled {} pending and {} running runs",
            report.cancelled_pending, report.cancelled_running
        );
    }
    Ok(())
}

/// Resolves on `Ctrl-C` (`SIGINT`) or, on Unix, `SIGTERM`.
pub async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            },
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
