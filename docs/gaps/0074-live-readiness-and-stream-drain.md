# 0074 — Readiness knows nothing of the broker session, the feed or the actors; open streams hold the drain

**Status**: partially closed (2026-12-27): items 1 (`Supervisor::health()`, `LiveHealth`, `/readyz` checks) and 2 (SSE `event: shutdown` on drain) are implemented; `server.telemetry` (`TelemetryFile`, `ServeTelemetryConfig`) config parsing, URL validation, and startup warning are wired (`opentelemetry-otlp` crate export awaits `Cargo.lock` addition).
**Filed**: 2026-12-25 — remainder of gap 0022 (closed in root plan 0027 step 18) · **Kind**: missing-wiring · **Severity**: low

## What's stubbed or hardcoded

- `/readyz` (`crates/tantra-runtime-server/src/probes.rs`) checks the database, the lakehouse root and the drain flag only. It has no broker-session check (`BrokerHealthProbe`), no feed-lag check and no actor-health check: `Supervisor` exposes no `health()` snapshot, and the `LiveExecution` handle stays inside `PreparedServer::serve_with_shutdown`, out of `AppState`'s reach.
- An open SSE run stream (`src/streams.rs`) ends only when its run ends, so a client watching a run makes the SIGTERM drain wait the whole `drain_timeout` and exit non-zero.
- No OTLP trace exporter; the `tantra-runtime` binary logs to stderr only (`--log-format text|json`).

## Why

None of these matter until a broker is connected (gap 0053): with no live session there is nothing to probe, and a workstation has no collector. Once live execution runs in a pod, a wedged session or a silent feed must take the pod out of service, and a rolling restart must not fail because a browser tab is watching a run.

## How to close it

1. `Supervisor::health()` returning per-actor state; keep a `LiveHealth` handle in `AppState` when live execution starts; `/readyz` reports `live_execution` and `broker_session` (from the adapter's session probe) and the age of the last bar or tick against a configured bound.
2. End SSE streams when `AppState::is_draining()` turns true (a final `event: shutdown`).
3. `server.telemetry` (`TelemetryFile` / `ServeTelemetryConfig`) parses and validates `otlp_endpoint` (`http://` / `https://`) and `service_name` and logs a structured warning when configured; wire `opentelemetry-otlp` exporter once `opentelemetry-otlp` is added to `Cargo.lock`.

**Verification**: `/readyz` 503 with a failed actor and with a stale feed; an SSE client open during drain does not delay shutdown past `drain_grace`; targeted `cargo test -p tantra-runtime-server --profile prod --test drain_metrics`.

## Related

- Root plan 0027 step 8 (live broker); gap 0053; root plan 0022 (deployment).
