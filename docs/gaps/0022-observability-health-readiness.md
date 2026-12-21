# 0022 — No readiness/liveness split, no served metrics, no request-id, broker metrics invisible, no TLS/drain contract

**Status**: partially closed (2026-12-09)
**Filed**: 2026-11-23 — workspace design review (root plan 0021) · **Kind**: deployment · **Severity**: medium
**Plan**: [0012](../plans/0012-api-design-review-2026-11.md)
**Checked against the code 2026-12-21**: SIGTERM is handled in `bootstrap`. `metrics_router` exists in `tantra-runtime-server/src/lib.rs`, but no router mounts it, so `/metrics` is not served.

## What's stubbed or hardcoded

Done: public root `GET /livez` and `GET /readyz` (database ping, lakehouse root readable; 503 names the failing check) in `probes.rs`; `x-request-id` propagated or generated on every response with a request span (`probes::request_id`); `tests/probes.rs`.

Remaining:

- `/readyz` does not check the run queue, feed lag or a broker session (`BrokerHealthProbe`); no draining state.
- No `/metrics` route: `crates/tantra-runtime-engine/src/actors/metrics.rs` `MetricsCollector::router()` has no non-test caller and no bridge to the `tantra-exec` `prometheus` registry; no tracing subscriber / JSON log config / OTLP exporter.
- `Supervisor` exposes no `health()` snapshot; `shutdown_gracefully` returns `Result<(), String>` (actors crate, owned by the actors batch).
- `lib.rs` `serve_with_config` is plain `axum::serve`; SIGTERM drain with audit flush and non-zero exit on timeout, and TLS termination docs, are not done; `bootstrap.rs` still uses `println!`.

## Why

Kubernetes needs `/livez` and `/readyz` (gate traffic until DB, lakehouse and feed are up, and while draining), Prometheus scraping and trace correlation. Today a wedged order path still reports `ok`, operators cannot alert on rate-limit queueing or broker latency, and there is nothing to hang a SIGTERM drain on.

## How to close it

Add the remaining readiness checks, serve `/metrics` behind an admin scope from the actors registry merged with `tantra-exec` `telemetry::registry()`, install a tracing subscriber, and accept SIGTERM with a drain.

**Verification**: `readyz` returns 503 when the DB is down; `/metrics` contains broker and actor series; request-id propagates; SIGTERM drain test. Gates: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `make check`, targeted `cargo test -p tantra-runtime-server --profile prod`.

## Related

- Root plan 0022 (observability, k8s probes); root plan 0019 P5.1.
- tantra-exec plan 0004 R1 (broker counters and probe); tantra-ui plan 0011 R4 (serve daemon basics, health/readiness/log consumers).
- Gap 0026 (single composition root hosts the shutdown/listen path).
