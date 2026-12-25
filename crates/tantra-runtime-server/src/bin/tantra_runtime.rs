//! `tantra-runtime`: the shipped server binary. Flags > `TANTRA_*` environment > `tantra.jsonc`
//! `server` block > defaults (`tantra_runtime_server::serve_config`). Exit codes: 0 clean stop,
//! 1 start-up or serving failure, 2 invalid configuration, arguments or a refused insecure bind.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use tantra_runtime_server::bootstrap::{ServerRuntime, StartupError, stop_signal};
use tantra_runtime_server::serve_config::{
    ServeEnv, ServeOverrides, load_server_file, load_server_file_at, resolve,
};

/// Run the Tantra runtime REST server.
#[derive(Parser, Debug)]
#[command(name = "tantra-runtime", version)]
struct Cli {
    /// Use this one `tantra.jsonc` instead of the user and project search.
    #[arg(long, value_name = "PATH")]
    config: Option<PathBuf>,
    /// Print the resolved configuration (secrets redacted) and exit.
    #[arg(long)]
    print_config: bool,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Socket address to bind (ip:port).
    #[arg(long)]
    addr: Option<SocketAddr>,
    /// Allowed CORS origin (repeatable).
    #[arg(long = "cors-origin")]
    cors_origins: Vec<String>,
    /// Permit an unauthenticated non-loopback bind.
    #[arg(long)]
    allow_insecure_bind: bool,
    #[arg(long)]
    tokens_file: Option<PathBuf>,
    #[arg(long)]
    audit_log_file: Option<PathBuf>,
    #[arg(long)]
    jwt_rsa_key: Option<PathBuf>,
    #[arg(long)]
    journals_dir: Option<PathBuf>,
    #[arg(long)]
    profiles_dir: Option<PathBuf>,
    #[arg(long)]
    portfolios_dir: Option<PathBuf>,
    #[arg(long)]
    dossiers_dir: Option<PathBuf>,
    #[arg(long)]
    operator_journal: Option<PathBuf>,
    #[arg(long)]
    risk_config: Option<PathBuf>,
    /// Directory for the hash-chained SEBI order-lifecycle audit journal.
    #[arg(long)]
    audit_journal_dir: Option<PathBuf>,
    #[arg(long)]
    max_in_flight: Option<usize>,
    #[arg(long)]
    compute_slots: Option<usize>,
    #[arg(long)]
    burst: Option<u32>,
    #[arg(long)]
    refill_per_sec: Option<u32>,
    #[arg(long)]
    default_timeout_ms: Option<u64>,
    #[arg(long)]
    study_timeout_ms: Option<u64>,
    /// Milliseconds to keep serving with `/readyz` at 503 after SIGTERM (default 0).
    #[arg(long)]
    drain_grace_ms: Option<u64>,
    /// Milliseconds in-flight requests get to finish on shutdown (default 30000).
    #[arg(long)]
    drain_timeout_ms: Option<u64>,
    /// Log output format; the filter comes from `RUST_LOG` (default `info`).
    #[arg(long, value_enum, default_value = "text")]
    log_format: LogFormat,
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum LogFormat {
    Text,
    Json,
}

fn init_logging(format: LogFormat) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    let _ = match format {
        LogFormat::Text => builder.try_init(),
        LogFormat::Json => builder.json().try_init(),
    };
}

impl Cli {
    fn overrides(&self) -> ServeOverrides {
        ServeOverrides {
            addr: self.addr,
            data_dir: self.data_dir.clone(),
            cors_origins: (!self.cors_origins.is_empty()).then(|| self.cors_origins.clone()),
            allow_insecure_bind: self.allow_insecure_bind.then_some(true),
            max_in_flight: self.max_in_flight,
            default_timeout: self.default_timeout_ms.map(Duration::from_millis),
            study_timeout: self.study_timeout_ms.map(Duration::from_millis),
            drain_grace: self.drain_grace_ms.map(Duration::from_millis),
            drain_timeout: self.drain_timeout_ms.map(Duration::from_millis),
            burst: self.burst,
            refill_per_sec: self.refill_per_sec,
            compute_slots: self.compute_slots,
            tokens_file: self.tokens_file.clone(),
            audit_log_file: self.audit_log_file.clone(),
            jwt_rsa_key: self.jwt_rsa_key.clone(),
            journals_dir: self.journals_dir.clone(),
            profiles_dir: self.profiles_dir.clone(),
            portfolios_dir: self.portfolios_dir.clone(),
            dossiers_dir: self.dossiers_dir.clone(),
            operator_journal: self.operator_journal.clone(),
            risk_config: self.risk_config.clone(),
            audit_journal_dir: self.audit_journal_dir.clone(),
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let config = match load_config(&cli) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("tantra-runtime: configuration error: {e}");
            return ExitCode::from(2);
        }
    };
    if cli.print_config {
        println!("{config:#?}");
        return ExitCode::SUCCESS;
    }
    init_logging(cli.log_format);
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tantra-runtime: cannot start the async runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(ServerRuntime::run(config, stop_signal())) {
        Ok(_) => ExitCode::SUCCESS,
        Err(e) => {
            if e.downcast_ref::<StartupError>().is_some_and(|s| {
                matches!(
                    s,
                    StartupError::UnauthenticatedNonLoopback { .. }
                        | StartupError::InvalidInsecureBindEnv { .. }
                )
            }) {
                eprintln!("tantra-runtime: configuration error: {e:#}");
                return ExitCode::from(2);
            }
            eprintln!("tantra-runtime: {e:#}");
            ExitCode::FAILURE
        }
    }
}

fn load_config(
    cli: &Cli,
) -> Result<tantra_runtime_server::ServeConfig, tantra_runtime_server::serve_config::ServeConfigError>
{
    let file = match &cli.config {
        Some(path) => load_server_file_at(path)?,
        None => {
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            load_server_file(&cwd, &|k| std::env::var(k).ok())?
        }
    };
    let env = ServeEnv::from_env()?;
    resolve(file, &env, &cli.overrides())
}
