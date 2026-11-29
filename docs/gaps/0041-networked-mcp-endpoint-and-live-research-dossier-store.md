# 0041 — No authenticated `/api/v2/mcp` endpoint, persistent `ResearchDossierStore`, or `/api/v2/stream` live dossier push

**Status**: open — partially closed. Slice B1 (2026-11-29): `research_dossiers` store (`ResearchDossierRepository`: `SqlxDossierStore` with `TANTRA_DATABASE_URL`, `FileDossierStore` otherwise) and caller-scoped `GET/POST /api/v2/research/dossiers[/{id}]` with server-side receipt checks. Slice B2: caller-scoped `research` channel on `/api/v2/stream` (`research_dossier_updated` events, ids filter by use case). Remaining: B3 `/api/v2/mcp` (after `tantra-agent` plan 0022) and `ResearchStepProgress` events (no producer until the agent side publishes steps)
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

## Decisions (2026-11-29, plan 0014 Phase B)

- **Order**: B1 dossier store + `GET/POST /api/v2/research/dossiers[/{id}]` with server-side receipt checks; B2 caller-scoped dossier event on `/api/v2/stream`; B3 `/api/v2/mcp` only after `tantra-agent` plan 0022 delivers the unified tool catalog (no throwaway MCP mount over the current chat registry).
- **Storage**: one `research_dossiers` row per dossier (caller, dossier id, use case, claimed and server status, question, created time as columns; the validated `tantra_core::ResearchDossier` as a JSON text column), SQLx when `TANTRA_DATABASE_URL` is set, a per-caller file store otherwise (same port/two-backend shape as portfolios). Not the lakehouse: dossiers are per-caller operational writes; the lakehouse stays a batch-written, read-only dataset for the runtime. Exporting published dossiers into the lakehouse for research is a possible later batch job.
- **Receipt policy**: evidence the server can disprove is rejected (422): an unknown `backtest_run_ids` entry (`RunStore`) or an unknown `lakehouse_commit_sha` (`ManifestResolver::load_commit`). Claims it cannot check are stored with a server check report and the effective status downgraded `verified` → `partial_unavailable`: `data_ref_ids` (agent-process memory) and run ownership (runs are not caller-scoped, gap 0018). The stored dossier keeps the agent's claimed receipt unchanged.

## Follow-ups noted during slice B1

- **`verified` never survives today**: every run citation adds an unverifiable `run_ownership` entry (gap 0018) and every data ref is unverifiable (agent-process store), so a claimed `verified` receipt is always stored as `partial_unavailable` until runs are caller-scoped and data refs are shared with the runtime.
- **Run-id existence oracle**: runs are not caller-scoped, so `201` vs `422 unknown_backtest_run` tells any caller whether a run id exists (gap 0018).
- **File backend cost**: `FileDossierStore::list` reads and parses every file in the caller's directory (≤ 500 × ≤ 1 MiB) per request and re-warns on corrupt files; one write lock serializes all callers' inserts. Fine for single-user dev; use the SQL backend for anything larger.
- **No delete / update**: dossiers are immutable evidence; a delete route can follow if the UI needs it.
- Receipts may cite at most 64 run ids and 64 data refs (`MAX_RECEIPT_EVIDENCE_IDS`); oversize dossiers are refused before any lookup.
- **Shared dossier broadcast** (B2): one 256-slot broadcast carries every caller's dossier events and each socket filters by owner, so a burst from one caller can make another caller's socket report `lagged`, and the `skipped` count includes other callers' events. Switch to per-caller channels if dossier volume grows.
