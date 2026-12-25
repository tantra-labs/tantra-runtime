//! Standalone `tantra-audit` operator binary for verifying, exporting, and reconciling Tantra
//! regulatory and authentication audit trails.

use clap::Parser;
use tantra_runtime_server::audit_cli::{AuditCli, run_audit_cli};

fn main() {
    let cli = AuditCli::parse();
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("failed to start tokio runtime: {err}");
            std::process::exit(1);
        }
    };
    let code = runtime.block_on(run_audit_cli(cli));
    std::process::exit(code);
}
