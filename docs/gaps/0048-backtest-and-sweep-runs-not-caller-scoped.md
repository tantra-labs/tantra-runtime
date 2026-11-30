# 0048 — Backtest and sweep runs are not scoped to the caller

**Status**: open
**Area**: `tantra-runtime-api-rest` (`runs.rs`, `service.rs` `RunService`, `RunStore`) (high: tenant isolation)
**Found**: 2026-11-30, while reviewing gap 0045 item 3 (`RuntimeRunJobPort` wired on `/api/v2/mcp`)

## What's missing

`runs.rs` handlers `post_backtests`, `get_backtest_by_id`, `post_sweeps` and `get_sweep_by_id` take
no `Caller`. A run is stored and loaded by its bare id (`runs.store().load(&id, RunKind::…)`), with
no owner recorded or checked. Any authenticated caller who knows or guesses another caller's run id
can read that run's result. This holds over `GET /api/v2/backtests/{id}` and `/sweeps/{id}`, and now
also over the MCP `get_backtest_run` / `get_sweep_job` tools, which call the same handlers in-process.

This breaks `.agents/rules/security-and-secrets.md` §2.1: user-scoped routes must extract `Caller`
and namespace resources by `(caller_id, resource)`.

## Why

The run store predates caller partitioning (paper accounts were partitioned per caller in
`c07e98b`). Runs were treated as shared research artifacts.

## How to close it

1. Record `owner` on every stored run (`RunStore` row/manifest). Treat existing rows as
   `DEFAULT_USER_ID`.
2. Add a `Caller` extractor to the four handlers. `get_*_by_id` returns 404 (not 403) for another
   caller's run, so ids don't leak.
3. Pass the MCP session's caller to `RuntimeRunJobPort` in place of the default caller. The port
   has no session context today, so this needs the session caller threaded through, the way
   `RuntimeDossierSink` uses `SessionCallers`.
4. Add a two-token negative test over HTTP and over `/api/v2/mcp`.
