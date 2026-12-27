//! One configuration source for the runtime server: `tantra.jsonc` (`server` block), the
//! registered `TANTRA_*` environment variables and command-line flags, resolved field by field
//! with precedence flag > env > file > defaults.
//!
//! Everything here runs once at start-up; the synchronous file reads are therefore acceptable
//! and must not be called on request paths.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use tantra_core::secret::SecretString;

use crate::bootstrap::{
    ALLOW_INSECURE_BIND_ENV, LiveAccountServeConfig, LiveBrokerKind, ServeConfig, ServeLiveConfig,
    ServeTelemetryConfig, parse_allow_insecure_bind_flag,
};

/// Environment variable naming the bind address.
pub const SERVE_ADDR_ENV: &str = "TANTRA_SERVE_ADDR";
/// Environment variable listing CORS origins (comma-separated).
pub const CORS_ORIGIN_ENV: &str = "TANTRA_CORS_ORIGIN";
/// Environment variable naming the market data directory.
pub const DATA_DIR_ENV: &str = "TANTRA_DATA_DIR";
/// Environment variable holding the database URL (secret).
pub const DATABASE_URL_ENV: &str = "TANTRA_DATABASE_URL";
/// Environment variable naming the library MCP command.
pub const LIBRARY_MCP_CMD_ENV: &str = "TANTRA_LIBRARY_MCP_CMD";
/// Environment variable holding the library MCP arguments (whitespace-split).
pub const LIBRARY_MCP_ARGS_ENV: &str = "TANTRA_LIBRARY_MCP_ARGS";
/// Environment variable naming the library data root.
pub const LIBRARY_DATA_ROOT_ENV: &str = "TANTRA_LIBRARY_DATA_ROOT";
/// Environment variable naming the file job registry.
pub const JOBS_PATH_ENV: &str = "TANTRA_JOBS_PATH";
/// Environment variable naming the regime instrument.
pub const REGIME_INSTRUMENT_ENV: &str = "TANTRA_REGIME_INSTRUMENT";
/// Environment variable naming the SQLite decision-audit database path or URL.
pub const DECISION_AUDIT_DB_ENV: &str = "TANTRA_DECISION_AUDIT_DB";

/// Failure while loading or resolving the server configuration.
#[derive(Debug, thiserror::Error)]
pub enum ServeConfigError {
    /// A value from an environment variable, file key or flag is invalid.
    #[error("invalid value for {name}: {value:?} ({reason})")]
    InvalidValue {
        /// Variable or key name.
        name: String,
        /// Offending value (never a secret).
        value: String,
        /// Why it was rejected.
        reason: String,
    },
    /// A configuration file could not be read.
    #[error("failed to read config file {}: {reason}", path.display())]
    FileRead {
        /// File path.
        path: PathBuf,
        /// I/O reason.
        reason: String,
    },
    /// A configuration file (or its `server` block) could not be parsed.
    #[error("failed to parse config file {}: {reason}", path.display())]
    FileParse {
        /// File path.
        path: PathBuf,
        /// Parse reason, naming unknown keys.
        reason: String,
    },
}

fn invalid(name: &str, value: &str, reason: impl Into<String>) -> ServeConfigError {
    ServeConfigError::InvalidValue {
        name: name.to_string(),
        value: value.to_string(),
        reason: reason.into(),
    }
}

/// `runs` keys of the `server` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunsFile {
    /// Run journal directory.
    pub journals_dir: Option<PathBuf>,
    /// Per-user profile directory.
    pub profiles_dir: Option<PathBuf>,
    /// Per-user portfolio directory.
    pub portfolios_dir: Option<PathBuf>,
    /// Research dossier directory.
    pub dossiers_dir: Option<PathBuf>,
    /// Operator trading-state journal file.
    pub operator_journal: Option<PathBuf>,
    /// Worker threads, one backtest each.
    pub max_concurrent_runs: Option<u64>,
    /// Pending-run queue bound.
    pub max_queued_runs: Option<u64>,
    /// Shutdown grace in seconds.
    pub shutdown_grace_secs: Option<u64>,
    /// Finished runs always kept.
    pub keep_runs: Option<u64>,
    /// Retention window in days.
    pub keep_days: Option<u64>,
}

/// `auth` keys of the `server` block. Raw secrets are never accepted: the JWT secret is a path.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthFile {
    /// Bearer token file.
    pub tokens_file: Option<PathBuf>,
    /// Auth audit log file.
    pub audit_log_file: Option<PathBuf>,
    /// File containing the HS256 secret (trimmed).
    pub jwt_secret_file: Option<PathBuf>,
    /// RS256 public key PEM.
    pub jwt_rsa_key: Option<PathBuf>,
    /// Expected `iss`.
    pub jwt_issuer: Option<String>,
    /// Expected `aud`.
    pub jwt_audience: Option<String>,
}

/// `risk` keys of the `server` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskFile {
    /// Risk limits TOML file.
    pub risk_config: Option<PathBuf>,
}

/// `audit` keys of the `server` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditFile {
    /// Directory for the hash-chained SEBI order-lifecycle audit journal.
    pub journal_dir: Option<PathBuf>,
}

/// `limits` keys of the `server` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsFile {
    /// Requests in flight.
    pub max_in_flight: Option<usize>,
    /// Ordinary route deadline in milliseconds.
    pub default_timeout_ms: Option<u64>,
    /// Study route deadline in milliseconds.
    pub study_timeout_ms: Option<u64>,
    /// Token-bucket capacity.
    pub burst: Option<u32>,
    /// Token-bucket refill per second.
    pub refill_per_sec: Option<u32>,
    /// CPU-heavy handler slots.
    pub compute_slots: Option<usize>,
    /// Readiness-503 grace before accepting stops, in milliseconds.
    pub drain_grace_ms: Option<u64>,
    /// In-flight drain deadline in milliseconds.
    pub drain_timeout_ms: Option<u64>,
}

/// One account entry in `server.live.accounts`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveAccountFile {
    /// Account identifier (`OrderRequest::client_id`).
    pub account: String,
    /// Broker adapter (`zerodha`, `upstox`, or `angelone`).
    pub broker: String,
    /// Product (`delivery`, `intraday`, `normal`, or `mtf`; defaults to `delivery`).
    pub product: Option<String>,
    /// Opening cash in INR as an exact decimal string (no JSON floats).
    pub opening_cash: String,
}

/// `live` keys of the `server` block (opt-in live execution).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveFile {
    /// Enable live execution beside the REST server (default `false`).
    pub enabled: Option<bool>,
    /// Accounts to trade.
    pub accounts: Option<Vec<LiveAccountFile>>,
    /// Policy for existing non-zero broker holdings at startup (`"refuse"` or `"allow"`).
    pub existing_holdings_policy: Option<String>,
    /// Periodic holdings comparison interval in seconds (`0` disables; default `60`).
    pub holdings_check_interval_secs: Option<u64>,
}

/// `telemetry` keys of the `server` block (gap 0074 item 3).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryFile {
    /// Optional OTLP collector endpoint (`http://...` or `https://...`).
    pub otlp_endpoint: Option<String>,
    /// Optional OpenTelemetry service name.
    pub service_name: Option<String>,
}

/// The operator-settable parts of the `server` block of `tantra.jsonc`.
///
/// Skipped (not file-settable): `trading_state`, `ingest`, `orders`, `fill`, raw JWT secret.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServeFile {
    /// Bind address.
    pub addr: Option<SocketAddr>,
    /// Market data directory.
    pub data_dir: Option<PathBuf>,
    /// CORS origins.
    pub cors_origins: Option<Vec<String>>,
    /// Permit unauthenticated non-loopback bind.
    pub allow_insecure_bind: Option<bool>,
    /// Run storage and retention.
    pub runs: Option<RunsFile>,
    /// Authentication.
    pub auth: Option<AuthFile>,
    /// Risk.
    pub risk: Option<RiskFile>,
    /// Regulatory audit trail.
    pub audit: Option<AuditFile>,
    /// Request limits.
    pub limits: Option<LimitsFile>,
    /// Opt-in live execution configuration.
    pub live: Option<LiveFile>,
    /// OpenTelemetry / OTLP export configuration.
    pub telemetry: Option<TelemetryFile>,
    /// Directory of the originating file; relative paths were resolved against it.
    #[serde(skip)]
    pub base_dir: Option<PathBuf>,
}

fn abs(base: &Path, p: &mut Option<PathBuf>) {
    if let Some(path) = p
        && path.is_relative()
    {
        *path = base.join(&*path);
    }
}

fn or<T>(high: Option<T>, low: Option<T>) -> Option<T> {
    high.or(low)
}

impl ServeFile {
    /// Parses a JSON5 `server` block, resolving relative paths against `base_dir`.
    pub fn from_value(
        value: serde_json::Value,
        path: &Path,
        base_dir: &Path,
    ) -> Result<Self, ServeConfigError> {
        let mut f: ServeFile =
            serde_json::from_value(value).map_err(|e| ServeConfigError::FileParse {
                path: path.to_path_buf(),
                reason: format!("server block: {e}"),
            })?;
        abs(base_dir, &mut f.data_dir);
        if let Some(r) = &mut f.runs {
            for p in [
                &mut r.journals_dir,
                &mut r.profiles_dir,
                &mut r.portfolios_dir,
                &mut r.dossiers_dir,
                &mut r.operator_journal,
            ] {
                abs(base_dir, p);
            }
        }
        if let Some(a) = &mut f.auth {
            for p in [
                &mut a.tokens_file,
                &mut a.audit_log_file,
                &mut a.jwt_secret_file,
                &mut a.jwt_rsa_key,
            ] {
                abs(base_dir, p);
            }
        }
        if let Some(r) = &mut f.risk {
            abs(base_dir, &mut r.risk_config);
        }
        if let Some(au) = &mut f.audit {
            abs(base_dir, &mut au.journal_dir);
        }
        f.base_dir = Some(base_dir.to_path_buf());
        Ok(f)
    }

    /// Field-wise merge: values in `self` win over `lower`.
    #[must_use]
    pub fn over(self, lower: ServeFile) -> ServeFile {
        let (r, lr) = (
            self.runs.unwrap_or_default(),
            lower.runs.unwrap_or_default(),
        );
        let (a, la) = (
            self.auth.unwrap_or_default(),
            lower.auth.unwrap_or_default(),
        );
        let (k, lk) = (
            self.risk.unwrap_or_default(),
            lower.risk.unwrap_or_default(),
        );
        let (au, lau) = (
            self.audit.unwrap_or_default(),
            lower.audit.unwrap_or_default(),
        );
        let (l, ll) = (
            self.limits.unwrap_or_default(),
            lower.limits.unwrap_or_default(),
        );
        let (lv, llv) = (
            self.live.unwrap_or_default(),
            lower.live.unwrap_or_default(),
        );
        let (tl, ltl) = (
            self.telemetry.unwrap_or_default(),
            lower.telemetry.unwrap_or_default(),
        );
        ServeFile {
            addr: or(self.addr, lower.addr),
            data_dir: or(self.data_dir, lower.data_dir),
            cors_origins: or(self.cors_origins, lower.cors_origins),
            allow_insecure_bind: or(self.allow_insecure_bind, lower.allow_insecure_bind),
            runs: Some(RunsFile {
                journals_dir: or(r.journals_dir, lr.journals_dir),
                profiles_dir: or(r.profiles_dir, lr.profiles_dir),
                portfolios_dir: or(r.portfolios_dir, lr.portfolios_dir),
                dossiers_dir: or(r.dossiers_dir, lr.dossiers_dir),
                operator_journal: or(r.operator_journal, lr.operator_journal),
                max_concurrent_runs: or(r.max_concurrent_runs, lr.max_concurrent_runs),
                max_queued_runs: or(r.max_queued_runs, lr.max_queued_runs),
                shutdown_grace_secs: or(r.shutdown_grace_secs, lr.shutdown_grace_secs),
                keep_runs: or(r.keep_runs, lr.keep_runs),
                keep_days: or(r.keep_days, lr.keep_days),
            }),
            auth: Some(AuthFile {
                tokens_file: or(a.tokens_file, la.tokens_file),
                audit_log_file: or(a.audit_log_file, la.audit_log_file),
                jwt_secret_file: or(a.jwt_secret_file, la.jwt_secret_file),
                jwt_rsa_key: or(a.jwt_rsa_key, la.jwt_rsa_key),
                jwt_issuer: or(a.jwt_issuer, la.jwt_issuer),
                jwt_audience: or(a.jwt_audience, la.jwt_audience),
            }),
            risk: Some(RiskFile {
                risk_config: or(k.risk_config, lk.risk_config),
            }),
            audit: Some(AuditFile {
                journal_dir: or(au.journal_dir, lau.journal_dir),
            }),
            limits: Some(LimitsFile {
                max_in_flight: or(l.max_in_flight, ll.max_in_flight),
                default_timeout_ms: or(l.default_timeout_ms, ll.default_timeout_ms),
                study_timeout_ms: or(l.study_timeout_ms, ll.study_timeout_ms),
                burst: or(l.burst, ll.burst),
                refill_per_sec: or(l.refill_per_sec, ll.refill_per_sec),
                compute_slots: or(l.compute_slots, ll.compute_slots),
                drain_grace_ms: or(l.drain_grace_ms, ll.drain_grace_ms),
                drain_timeout_ms: or(l.drain_timeout_ms, ll.drain_timeout_ms),
            }),
            live: Some(LiveFile {
                enabled: or(lv.enabled, llv.enabled),
                accounts: or(lv.accounts, llv.accounts),
                existing_holdings_policy: or(
                    lv.existing_holdings_policy,
                    llv.existing_holdings_policy,
                ),
                holdings_check_interval_secs: or(
                    lv.holdings_check_interval_secs,
                    llv.holdings_check_interval_secs,
                ),
            }),
            telemetry: Some(TelemetryFile {
                otlp_endpoint: or(tl.otlp_endpoint, ltl.otlp_endpoint),
                service_name: or(tl.service_name, ltl.service_name),
            }),
            base_dir: or(self.base_dir, lower.base_dir),
        }
    }
}

/// Registered `TANTRA_*` environment values, parsed.
#[derive(Clone, Default)]
pub struct ServeEnv {
    /// `TANTRA_SERVE_ADDR`.
    pub addr: Option<SocketAddr>,
    /// `TANTRA_CORS_ORIGIN`, split on commas.
    pub cors_origins: Option<Vec<String>>,
    /// `TANTRA_DATA_DIR`.
    pub data_dir: Option<PathBuf>,
    /// `TANTRA_ALLOW_INSECURE_BIND`.
    pub allow_insecure_bind: Option<bool>,
    /// `TANTRA_DATABASE_URL` (secret).
    pub database_url: Option<SecretString>,
    /// `TANTRA_LIBRARY_MCP_CMD`.
    pub library_mcp_cmd: Option<String>,
    /// `TANTRA_LIBRARY_MCP_ARGS`, whitespace-split.
    pub library_mcp_args: Vec<String>,
    /// `TANTRA_LIBRARY_DATA_ROOT`.
    pub library_data_root: Option<PathBuf>,
    /// `TANTRA_JOBS_PATH`.
    pub jobs_path: Option<PathBuf>,
    /// `TANTRA_REGIME_INSTRUMENT`.
    pub regime_instrument: Option<String>,
    /// `TANTRA_DECISION_AUDIT_DB`.
    pub decision_audit_db: Option<String>,
    /// `TANTRA_HOME`: when set, the run-state dirs default to `<home>/state/<name>`
    /// (a relative home is made absolute against the current dir at resolve time).
    pub home: Option<PathBuf>,
}

impl std::fmt::Debug for ServeEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeEnv")
            .field("addr", &self.addr)
            .field("cors_origins", &self.cors_origins)
            .field("data_dir", &self.data_dir)
            .field("allow_insecure_bind", &self.allow_insecure_bind)
            .field(
                "database_url",
                &self.database_url.as_ref().map(|_| "[REDACTED]"),
            )
            .field("library_mcp_cmd", &self.library_mcp_cmd)
            .field("library_mcp_args", &self.library_mcp_args)
            .field("library_data_root", &self.library_data_root)
            .field("jobs_path", &self.jobs_path)
            .field("regime_instrument", &self.regime_instrument)
            .field(
                "decision_audit_db",
                &self.decision_audit_db.as_ref().map(|_| "[REDACTED]"),
            )
            .field("home", &self.home)
            .finish()
    }
}

impl ServeEnv {
    /// Parses the registered variables through `lookup`; unset or empty values are absent.
    pub fn from_lookup(lookup: &dyn Fn(&str) -> Option<String>) -> Result<Self, ServeConfigError> {
        let get = |name: &str| lookup(name).filter(|v| !v.trim().is_empty());
        let addr = get(SERVE_ADDR_ENV)
            .map(|v| {
                v.trim()
                    .parse::<SocketAddr>()
                    .map_err(|e| invalid(SERVE_ADDR_ENV, &v, e.to_string()))
            })
            .transpose()?;
        let cors_origins = get(CORS_ORIGIN_ENV).map(|v| {
            v.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        });
        let allow_insecure_bind = get(ALLOW_INSECURE_BIND_ENV)
            .map(|v| {
                parse_allow_insecure_bind_flag(&v)
                    .map_err(|e| invalid(ALLOW_INSECURE_BIND_ENV, &v, e.to_string()))
            })
            .transpose()?;
        Ok(Self {
            addr,
            cors_origins,
            data_dir: get(DATA_DIR_ENV).map(PathBuf::from),
            allow_insecure_bind,
            database_url: get(DATABASE_URL_ENV).map(SecretString::from),
            library_mcp_cmd: get(LIBRARY_MCP_CMD_ENV),
            library_mcp_args: get(LIBRARY_MCP_ARGS_ENV)
                .map(|v| v.split_whitespace().map(str::to_string).collect())
                .unwrap_or_default(),
            library_data_root: get(LIBRARY_DATA_ROOT_ENV).map(PathBuf::from),
            jobs_path: get(JOBS_PATH_ENV).map(PathBuf::from),
            regime_instrument: get(REGIME_INSTRUMENT_ENV),
            decision_audit_db: get(DECISION_AUDIT_DB_ENV),
            home: get("TANTRA_HOME").map(PathBuf::from),
        })
    }

    /// Parses the process environment.
    pub fn from_env() -> Result<Self, ServeConfigError> {
        Self::from_lookup(&|k| std::env::var(k).ok())
    }
}

/// The flag layer: only what the command line set.
#[derive(Debug, Clone, Default)]
pub struct ServeOverrides {
    /// `--addr`.
    pub addr: Option<SocketAddr>,
    /// `--data-dir`.
    pub data_dir: Option<PathBuf>,
    /// `--cors-origin` (repeated).
    pub cors_origins: Option<Vec<String>>,
    /// `--allow-insecure-bind`.
    pub allow_insecure_bind: Option<bool>,
    /// Requests in flight.
    pub max_in_flight: Option<usize>,
    /// Ordinary route deadline.
    pub default_timeout: Option<Duration>,
    /// Study route deadline.
    pub study_timeout: Option<Duration>,
    /// Token-bucket capacity.
    pub burst: Option<u32>,
    /// Token-bucket refill per second.
    pub refill_per_sec: Option<u32>,
    /// CPU-heavy handler slots.
    pub compute_slots: Option<usize>,
    /// Readiness-503 grace before accepting stops.
    pub drain_grace: Option<Duration>,
    /// In-flight drain deadline.
    pub drain_timeout: Option<Duration>,
    /// `--tokens-file`.
    pub tokens_file: Option<PathBuf>,
    /// `--audit-log-file`.
    pub audit_log_file: Option<PathBuf>,
    /// `--jwt-rsa-key`.
    pub jwt_rsa_key: Option<PathBuf>,
    /// `--journals-dir`.
    pub journals_dir: Option<PathBuf>,
    /// `--profiles-dir`.
    pub profiles_dir: Option<PathBuf>,
    /// `--portfolios-dir`.
    pub portfolios_dir: Option<PathBuf>,
    /// `--dossiers-dir`.
    pub dossiers_dir: Option<PathBuf>,
    /// `--operator-journal`.
    pub operator_journal: Option<PathBuf>,
    /// `--risk-config`.
    pub risk_config: Option<PathBuf>,
    /// `--audit-journal-dir`.
    pub audit_journal_dir: Option<PathBuf>,
}

fn read_json5(path: &Path) -> Result<serde_json::Value, ServeConfigError> {
    let text = std::fs::read_to_string(path).map_err(|e| ServeConfigError::FileRead {
        path: path.to_path_buf(),
        reason: e.to_string(),
    })?;
    json5::from_str(&text).map_err(|e| ServeConfigError::FileParse {
        path: path.to_path_buf(),
        reason: e.to_string(),
    })
}

/// Reads the user then project `tantra.jsonc`, takes each `server` block and merges them
/// (project wins). `None` when neither file has a `server` block. Start-up only (sync I/O).
pub fn load_server_file(
    cwd: &Path,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Option<ServeFile>, ServeConfigError> {
    let (user, project) = tantra_agent_llm::config_paths(cwd, env);
    let mut merged: Option<ServeFile> = None;
    for path in [user, project].into_iter().flatten() {
        let mut doc = read_json5(&path)?;
        let Some(block) = doc.as_object_mut().and_then(|o| o.remove("server")) else {
            continue;
        };
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        let file = ServeFile::from_value(block, &path, base)?;
        merged = Some(match merged {
            Some(lower) => file.over(lower),
            None => file,
        });
    }
    Ok(merged)
}

/// Reads one explicit `tantra.jsonc` (`--config`) and takes its `server` block.
/// `None` when the file has no `server` block. Start-up only (sync I/O).
pub fn load_server_file_at(path: &Path) -> Result<Option<ServeFile>, ServeConfigError> {
    let mut doc = read_json5(path)?;
    let Some(block) = doc.as_object_mut().and_then(|o| o.remove("server")) else {
        return Ok(None);
    };
    let base = path.parent().unwrap_or_else(|| Path::new("."));
    ServeFile::from_value(block, path, base).map(Some)
}

/// Resolves the final [`ServeConfig`]: flag > env > file > defaults, per field.
pub fn resolve(
    file: Option<ServeFile>,
    env: &ServeEnv,
    flags: &ServeOverrides,
) -> Result<ServeConfig, ServeConfigError> {
    let file = file.unwrap_or_default();
    let data_dir = flags
        .data_dir
        .clone()
        .or_else(|| env.data_dir.clone())
        .or_else(|| file.data_dir.clone())
        .unwrap_or_else(|| PathBuf::from("data"));
    let mut c = ServeConfig::new(data_dir);
    if let Some(a) = flags.addr.or(env.addr).or(file.addr) {
        c.addr = a;
    }
    if let Some(o) = flags
        .cors_origins
        .clone()
        .or_else(|| env.cors_origins.clone())
        .or_else(|| file.cors_origins.clone())
    {
        c.cors_origins = o;
    }
    if let Some(b) = flags
        .allow_insecure_bind
        .or(env.allow_insecure_bind)
        .or(file.allow_insecure_bind)
    {
        c.allow_insecure_bind = b;
    }
    {
        let r = file.runs.unwrap_or_default();
        let d = &mut c.runs;
        if let Some(home) = env.home.as_ref() {
            let home = if home.is_absolute() {
                home.clone()
            } else {
                std::env::current_dir()
                    .map(|cwd| cwd.join(home))
                    .map_err(|e| {
                        invalid(
                            "TANTRA_HOME",
                            &home.display().to_string(),
                            format!("relative path and the current directory is unreadable: {e}"),
                        )
                    })?
            };
            let state = home.join("state");
            d.journals_dir = state.join("journals");
            d.profiles_dir = state.join("profiles");
            d.portfolios_dir = state.join("portfolios");
            d.dossiers_dir = state.join("dossiers");
        }
        if let Some(v) = flags.journals_dir.clone().or(r.journals_dir) {
            d.journals_dir = v;
        }
        if let Some(v) = flags.profiles_dir.clone().or(r.profiles_dir) {
            d.profiles_dir = v;
        }
        if let Some(v) = flags.portfolios_dir.clone().or(r.portfolios_dir) {
            d.portfolios_dir = v;
        }
        if let Some(v) = flags.dossiers_dir.clone().or(r.dossiers_dir) {
            d.dossiers_dir = v;
        }
        d.operator_journal = flags
            .operator_journal
            .clone()
            .or(r.operator_journal)
            .or(d.operator_journal.take());
        d.max_concurrent_runs = r.max_concurrent_runs.or(d.max_concurrent_runs);
        if let Some(v) = r.max_queued_runs {
            d.max_queued_runs = v;
        }
        if let Some(v) = r.shutdown_grace_secs {
            d.shutdown_grace_secs = v;
        }
        if let Some(v) = r.keep_runs {
            d.keep_runs = v;
        }
        if let Some(v) = r.keep_days {
            d.keep_days = v;
        }
    }
    if let Some(a) = file.auth {
        c.auth.tokens_file = a.tokens_file;
        c.auth.audit_log_file = a.audit_log_file;
        c.auth.jwt_rsa_key = a.jwt_rsa_key;
        if let Some(v) = a.jwt_issuer {
            c.auth.jwt_issuer = v;
        }
        if let Some(v) = a.jwt_audience {
            c.auth.jwt_audience = v;
        }
        if let Some(path) = a.jwt_secret_file {
            let secret =
                std::fs::read_to_string(&path).map_err(|e| ServeConfigError::FileRead {
                    path: path.clone(),
                    reason: e.to_string(),
                })?;
            let secret = secret.trim();
            if secret.is_empty() {
                // Fail closed: an empty file must not become an empty (forgeable) HMAC key.
                return Err(invalid(
                    "auth.jwt_secret_file",
                    &path.display().to_string(),
                    "file is empty",
                ));
            }
            c.auth.jwt_secret = Some(secret.to_string());
        }
    }
    if let Some(k) = file.risk {
        c.risk.risk_config = k.risk_config;
    }
    if let Some(au) = file.audit {
        c.audit.journal_dir = au.journal_dir;
    }
    // Flag layer for the path settings that have no env name (flag > file).
    if let Some(v) = &flags.tokens_file {
        c.auth.tokens_file = Some(v.clone());
    }
    if let Some(v) = &flags.audit_log_file {
        c.auth.audit_log_file = Some(v.clone());
    }
    if let Some(v) = &flags.jwt_rsa_key {
        c.auth.jwt_rsa_key = Some(v.clone());
    }
    if let Some(v) = &flags.risk_config {
        c.risk.risk_config = Some(v.clone());
    }
    if let Some(v) = &flags.audit_journal_dir {
        c.audit.journal_dir = Some(v.clone());
    }
    c.extras = crate::bootstrap::ServeExtrasConfig {
        library_mcp_cmd: env.library_mcp_cmd.clone(),
        library_mcp_args: env.library_mcp_args.clone(),
        library_data_root: env.library_data_root.clone(),
        jobs_path: env.jobs_path.clone(),
        regime_instrument: env.regime_instrument.clone(),
        decision_audit_db: env.decision_audit_db.clone(),
    };
    let fl = file.limits.unwrap_or_default();
    let lim = &mut c.limits;
    if let Some(v) = flags.max_in_flight.or(fl.max_in_flight) {
        lim.max_in_flight = v;
    }
    if let Some(v) = flags
        .default_timeout
        .or(fl.default_timeout_ms.map(Duration::from_millis))
    {
        lim.default_timeout = v;
    }
    if let Some(v) = flags
        .study_timeout
        .or(fl.study_timeout_ms.map(Duration::from_millis))
    {
        lim.study_timeout = v;
    }
    if let Some(v) = flags.burst.or(fl.burst) {
        lim.burst = v;
    }
    if let Some(v) = flags.refill_per_sec.or(fl.refill_per_sec) {
        lim.refill_per_sec = v;
    }
    if let Some(v) = flags.compute_slots.or(fl.compute_slots) {
        lim.compute_slots = v;
    }
    if let Some(v) = flags
        .drain_grace
        .or(fl.drain_grace_ms.map(Duration::from_millis))
    {
        lim.drain_grace = v;
    }
    if let Some(v) = flags
        .drain_timeout
        .or(fl.drain_timeout_ms.map(Duration::from_millis))
    {
        lim.drain_timeout = v;
    }
    if lim.drain_timeout.is_zero() {
        return Err(invalid("limits", "drain_timeout=0", "must be > 0"));
    }
    if lim.compute_slots == 0 || lim.max_in_flight == 0 {
        return Err(invalid(
            "limits",
            &format!(
                "max_in_flight={} compute_slots={}",
                lim.max_in_flight, lim.compute_slots
            ),
            "must be >= 1",
        ));
    }
    if let Some(live) = file.live {
        let mut resolved_accounts = Vec::new();
        for acct in live.accounts.unwrap_or_default() {
            if acct.account.trim().is_empty() {
                return Err(invalid(
                    "live.accounts[].account",
                    &acct.account,
                    "must not be empty",
                ));
            }
            let broker = match acct.broker.trim().to_ascii_lowercase().as_str() {
                "zerodha" => LiveBrokerKind::Zerodha,
                "upstox" => LiveBrokerKind::Upstox,
                "angelone" => LiveBrokerKind::AngelOne,
                _ => {
                    return Err(invalid(
                        "live.accounts[].broker",
                        &acct.broker,
                        "expected zerodha, upstox, or angelone",
                    ));
                }
            };
            let product = match acct.product.as_deref().map(str::trim) {
                None => tantra_exec_core::Product::Delivery,
                Some(p) => match p.to_ascii_lowercase().as_str() {
                    "delivery" | "cnc" => tantra_exec_core::Product::Delivery,
                    "intraday" | "mis" => tantra_exec_core::Product::Intraday,
                    "normal" | "nrml" => tantra_exec_core::Product::Normal,
                    "mtf" => tantra_exec_core::Product::Mtf,
                    _ => {
                        return Err(invalid(
                            "live.accounts[].product",
                            p,
                            "expected delivery, intraday, normal, or mtf",
                        ));
                    }
                },
            };
            let opening_cash = rust_decimal::Decimal::from_str_exact(acct.opening_cash.trim())
                .map_err(|e| {
                    invalid(
                        "live.accounts[].opening_cash",
                        &acct.opening_cash,
                        format!("expected exact decimal string: {e}"),
                    )
                })?;
            if opening_cash < rust_decimal::Decimal::ZERO {
                return Err(invalid(
                    "live.accounts[].opening_cash",
                    &acct.opening_cash,
                    "must be non-negative",
                ));
            }
            resolved_accounts.push(LiveAccountServeConfig {
                account: acct.account.trim().to_string(),
                broker,
                product,
                opening_cash,
            });
        }
        let existing_holdings_policy = match live.existing_holdings_policy.as_deref().map(str::trim)
        {
            None => tantra_runtime_engine::actors::ExistingHoldingsPolicy::Refuse,
            Some(p) => match p.to_ascii_lowercase().as_str() {
                "refuse" => tantra_runtime_engine::actors::ExistingHoldingsPolicy::Refuse,
                "allow" => tantra_runtime_engine::actors::ExistingHoldingsPolicy::Allow,
                _ => {
                    return Err(invalid(
                        "live.existing_holdings_policy",
                        p,
                        "expected refuse or allow",
                    ));
                }
            },
        };
        let holdings_check_interval = match live.holdings_check_interval_secs {
            None => Some(Duration::from_secs(60)),
            Some(0) => None,
            Some(secs) => Some(Duration::from_secs(secs)),
        };
        c.live = ServeLiveConfig {
            enabled: live.enabled.unwrap_or(false),
            accounts: resolved_accounts,
            existing_holdings_policy,
            holdings_check_interval,
        };
    }
    if let Some(telemetry) = file.telemetry {
        let mut resolved = ServeTelemetryConfig::default();
        if let Some(endpoint) = telemetry.otlp_endpoint {
            let trimmed = endpoint.trim();
            if trimmed.is_empty()
                || (!trimmed.starts_with("http://") && !trimmed.starts_with("https://"))
            {
                return Err(invalid(
                    "telemetry.otlp_endpoint",
                    &endpoint,
                    "expected an http:// or https:// URL",
                ));
            }
            resolved.otlp_endpoint = Some(trimmed.to_string());
        }
        if let Some(service_name) = telemetry.service_name {
            let trimmed = service_name.trim();
            if trimmed.is_empty() {
                return Err(invalid(
                    "telemetry.service_name",
                    &service_name,
                    "must not be empty",
                ));
            }
            resolved.service_name = Some(trimmed.to_string());
        }
        c.telemetry = resolved;
    }
    Ok(c)
}
