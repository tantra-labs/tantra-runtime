# Server configuration

`tantra-runtime` (and `tantra serve` in `tantra-ui`) resolve one `ServeConfig` through
`tantra_runtime_server::serve_config::resolve`. Precedence, per field: **flag > environment >
file > default**. The environment variables are listed, with all other `TANTRA_*` settings, in
the generated [`tantra-core/docs/config-reference.md`](../../../tantra-core/docs/config-reference.md).

## Where the file comes from

The `server` block of `tantra.jsonc` (JSON5: comments and trailing commas allowed). Without
`--config <path>`, the user file (`$XDG_CONFIG_HOME/tantra/tantra.jsonc`, else
`~/.config/tantra/tantra.jsonc`) and the nearest project file (searched upward from the current
directory) are both read and merged field by field, the project file winning. Unknown keys are
an error. Relative paths in a file resolve against that file's directory. `tantra-runtime
--print-config` prints the resolved configuration with secrets redacted.

## Keys, variables and flags

| `server` key | Environment | Flag | Default |
|---|---|---|---|
| `addr` | `TANTRA_SERVE_ADDR` | `--addr` | `127.0.0.1:8000` |
| `data_dir` | `TANTRA_DATA_DIR` | `--data-dir` | `data` |
| `cors_origins` (list) | `TANTRA_CORS_ORIGIN` (comma-separated) | `--cors-origin` (repeatable) | none (CORS off); `*` is refused |
| `allow_insecure_bind` | `TANTRA_ALLOW_INSECURE_BIND` | `--allow-insecure-bind` | `false` |
| `runs.journals_dir`, `runs.profiles_dir`, `runs.portfolios_dir`, `runs.dossiers_dir` | `TANTRA_HOME` sets the default root: `<home>/state/<name>` | `--journals-dir`, `--profiles-dir`, `--portfolios-dir`, `--dossiers-dir` | `data/<name>` without `TANTRA_HOME` |
| `runs.operator_journal` | | `--operator-journal` | none |
| `runs.max_concurrent_runs`, `runs.max_queued_runs`, `runs.shutdown_grace_secs`, `runs.keep_runs`, `runs.keep_days` | | | available parallelism, 64, 10, 1000, 30 |
| `auth.tokens_file` | | `--tokens-file` | none |
| `auth.jwt_secret_file` (HS256 secret, trimmed; empty is an error) | | | none |
| `auth.jwt_rsa_key` (RS256 public key PEM) | | `--jwt-rsa-key` | none |
| `auth.jwt_issuer`, `auth.jwt_audience` | | | `honba` (legacy, see root gap 0028), `tantra-api` |
| `auth.audit_log_file` | | `--audit-log-file` | none |
| `risk.risk_config` (TOML with a `[risk]` table) | | `--risk-config` | built-in limits |
| `limits.max_in_flight`, `limits.default_timeout_ms`, `limits.study_timeout_ms`, `limits.burst`, `limits.refill_per_sec`, `limits.compute_slots` | | `--max-in-flight`, `--default-timeout-ms`, `--study-timeout-ms`, `--burst`, `--refill-per-sec`, `--compute-slots` | 512, 10000, 120000, 200, 100, available parallelism |
| | `TANTRA_DATABASE_URL` (secret) | | SQLite/JSON files under the data dir |
| | `TANTRA_LIBRARY_MCP_CMD`, `TANTRA_LIBRARY_MCP_ARGS`, `TANTRA_LIBRARY_DATA_ROOT`, `TANTRA_JOBS_PATH`, `TANTRA_REGIME_INSTRUMENT` | | unset |

A raw JWT secret is not accepted in the file; put it in a file named by `auth.jwt_secret_file`.

## Bind security (fail closed)

A non-loopback `addr` without authentication (`auth.tokens_file`, a JWT secret or an RSA key)
is refused before any start-up work, unless `allow_insecure_bind` is explicitly true.
`tantra-runtime` exits 2 for a refused bind or any configuration error and 1 for other start-up
failures.

## Not configurable yet

Tracing goes to stderr through `RUST_LOG`; there is no OTLP exporter or endpoint setting
(metrics, readiness and SIGTERM draining are runtime gap 0022, root plan 0027 step 18).
`trading_state`, bar ingest, order approval and fill settings have no `server` keys yet;
`tantra serve` sets the order approval settings from its own flags.
