# 0046 — Missing `/api/v2/options/oi-timeseries` and `/api/v2/futures/buildup-cycle` REST & MCP endpoints for Derivatives Labs

**Status**: open
**Area**: `tantra-runtime-api`, `tantra-runtime-api-rest` (`options_chain.rs`, `v2_canonical.rs`, `openapi.rs`, `tool_runtime.rs`) (medium)
**Related**: `tantra-market/docs/gaps/0020-options-intraday-oi-timeseries-and-futures-buildup-projections.md`, `tantra-data/docs/gaps/0037-intraday-chain-timeseries-and-rolling-futures-oi-cycle-projections.md`, `tantra-ui-web` design `0003` (`Options Lab` & `Futures Lab`)

## What's missing

1. **`GET /api/v2/options/oi-timeseries`**:
   - `GET /api/v2/options/chain` (closed gap `0016`) serves a single point-in-time option chain snapshot, but `OptionsLabWorkbench` (`tantra-ui-web/src/components/organisms/derivatives/OptionsLabWorkbench.tsx`) and UC2 options research agents also need minute-by-minute intraday `PE − CE` OI difference, PCR trajectory, ATM/OTM straddle premium decay, `SmartOiZone` institutional clusters, and expired-chain session replay (`as_of` / `expiry`) from `tantra-market` gap `0020`.
2. **`GET /api/v2/futures/buildup-cycle`**:
   - `FuturesLabWorkbench` (`tantra-ui-web/src/components/organisms/derivatives/FuturesLabWorkbench.tsx`) and UC1/UC3 swing/regime agents need a canonical REST & MCP surface returning the F&O universe's 4-phase buildup (`Long Buildup`, `Short Buildup`, `Short Covering`, `Long Unwinding`), sector buildup heatmap aggregates, futures-vs-spot basis & annualized carry, and 50-session OI sentiment cycle scanner (`|LB - SB| <= 5` range-bound option-sell detector).
3. **Unified `ToolCatalog` exposure**:
   - Neither endpoint is registered yet as a `UnifiedTool` (`options_oi_timeseries`, `futures_buildup_cycle`) on `/api/v2/mcp` and `/api/v2/acp` with `DataRefId` provenance for `ResearchDossier` receipts.

## Why

`tantra-ui-web` shipped `Options Lab` and `Futures Lab` dual-mount workbenches (`Dockview` panels `"options-lab"` / `"futures-lab"` + embedded `Research` tabs) over `GET /api/v2/options/chain`, `/quotes`, and `/bars` with explicit `ShieldCheck` provenance notices citing this gap for intraday OI timeseries and 50-session futures OI bhavcopy history.

## How to close it

1. Add string-serialized `Decimal` wire DTOs (`OptionsOiTimeseriesResponse`, `FuturesBuildupCycleResponse`) in `tantra-runtime-api` (`JsonSchema` + `deny_unknown_fields`) and register `GET /api/v2/options/oi-timeseries` and `GET /api/v2/futures/buildup-cycle` in `v2_canonical.rs`, `RouteTable`, and `schema/openapi.v2.json` (`Caller`-scoped, fail-closed `503 service_unavailable` when lakehouse/live readers are absent).
2. Wire both handlers to `IntradayChainTimeseriesReader` and `FuturesContinuousOiReader` (`tantra-market` gap `0020`).
3. Expose `options_oi_timeseries` and `futures_buildup_cycle` in `ToolCatalog` so in-process Copilot and external Claude/Gemini MCP agents attach server-verified derivatives positioning receipts into `ResearchDossier`s, and repoint `tantra-ui-web/src/lib/{options-lab,futures-lab}.ts` to the new v2 endpoints.
