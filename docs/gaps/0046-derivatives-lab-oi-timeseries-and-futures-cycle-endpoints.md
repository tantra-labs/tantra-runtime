# 0046 — Derivatives Labs: `ToolCatalog` exposure and universe-wide futures heatmap still missing

**Status**: partial (2026-12-20) — REST endpoints landed; remainder below
**Area**: `tantra-runtime-api-rest` (`derivatives_lab.rs`, `tool_runtime.rs`); `tantra-agent` tool catalog (upstream) (medium)
**Related**: `tantra-market/docs/gaps/0020-options-intraday-oi-timeseries-and-futures-buildup-projections.md`, `tantra-data/docs/gaps/0037-intraday-chain-timeseries-and-rolling-futures-oi-cycle-projections.md`, `tantra-ui-web` design `0003` (`Options Lab` & `Futures Lab`)

## Done

`GET /api/v2/options/oi-timeseries` (minute-level `PE - CE` OI, PCR, ATM straddle decay, Smart OI
zones, expired-expiry replay via `expiry` / `as_of`, capped by `limit`) and
`GET /api/v2/futures/buildup-cycle` (per-session 4-phase buildup, basis / annualized carry,
`FuturesCycleScanner` regime, capped by `sessions`) are served by `derivatives_lab.rs` over
`IntradayChainTimeseriesReader` (lakehouse first, live ring buffer second) and
`FuturesContinuousOiReader`, `read` scope, fail-closed `503` when the futures reader is absent,
`404` for no data, no fabricated empties. In the route inventory, `openapi.v2.json` and
`tests/derivatives_lab.rs`.

## What's missing

1. **Unified `ToolCatalog` exposure** (`options_oi_timeseries`, `futures_buildup_cycle` on
   `/api/v2/mcp` and `/api/v2/acp` with `DataRefId` provenance). The tool definitions and their
   market-reader port live in `tantra-agent` (`tantra-agent-chat-tools` `MarketReader`), which has
   neither; the runtime can only implement a port once upstream defines it. **Upstream-owned.**
2. **Universe-wide futures view**: the F&O universe buildup list and the sector buildup heatmap
   need a per-underlying listing port on `FuturesContinuousOiReader` (it only reads one
   underlying) plus the `classifications` reader; the endpoint serves one `symbol` today.
3. Repoint `tantra-ui-web/src/lib/{options-lab,futures-lab}.ts` to the new endpoints (consumer).

## How to close it

Add the tools upstream (item 1), then implement the port over the two handlers' shared builders
in `derivatives_lab.rs`. For item 2 add `list_futures_underlyings` to the reader port upstream.
