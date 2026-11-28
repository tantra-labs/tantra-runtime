# 0041 — No authenticated `/api/v2/mcp` endpoint, persistent `ResearchDossierStore`, or `/api/v2/stream` live dossier push

**Status**: open
**Target Scope**: `tantra-runtime-api`, `tantra-runtime-api-rest` (`mcp.rs`, `dossiers.rs`, `stream.rs`), `tantra-runtime-persistence`
**Plan**: [`0014`](../plans/0014-unified-portfolio-valuation-cashflow-backtest-and-mcp-dossier-hub.md) (root [`0024`](../../../docs/plans/0024-autonomous-portfolio-aware-verifiable-research-platform.md), root gap [`0031`](../../../docs/gaps/0031-mcp-chat-tool-split-and-external-agent-ui-blindness.md))

## What's missing

1. `tantra-runtime-api-rest` serves ACP at `/api/v2/acp`, **but mounts no authenticated `/api/v2/mcp` endpoint** sharing `AppState` (`Caller` portfolio, `RunStore`, `ManifestResolver`, `RiskEngine`, `DataReferenceStore`). External Claude/Gemini clients spawn standalone `mcp_stdio_server` processes that cannot read runtime state or push outputs to the open UI.
2. There is no SQLx `research_dossiers` persistence table, no `/api/v2/research/dossiers` REST resource, and no `research_dossier` event topic on `/api/v2/stream` to drive live hydration of the **Research** tab.

## Why

`tantra-agent-mcp` was initially built as a standalone stdio server before `tantra-runtime` became the single `Caller`-partitioned composition root (`plan 0012`).

## How to close it

1. Mount `UnifiedToolCatalog` at `POST/GET /api/v2/mcp` (MCP Streamable-HTTP / SSE) behind `auth_middleware` (`Caller` scoping, bounded session table, `spawn_blocking` / job-offload for CPU work), and add a thin proxy mode in `mcp_stdio_server` for stdio-only MCP hosts.
2. Add SQLx `research_dossiers` persistence + `GET/POST /api/v2/research/dossiers` + `GET /api/v2/research/dossiers/{id}` with strict server-side `VerificationReceipt` validation (`RunStore` + `ManifestResolver` + `DataReferenceStore`).
3. Broadcast `StreamEvent::ResearchDossierUpdated` and `StreamEvent::ResearchStepProgress` (scoped to `Caller`) on `/api/v2/stream` so `tantra-ui-web` and `tantra-tui` update the **Research** tab live even when the agent is running externally in Claude Code or Gemini CLI.
