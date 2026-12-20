# 0047 — Research progress reaches only chat sessions, not external MCP clients

**Status**: partial (2026-12-20)
**Area**: `tantra-runtime-api-rest` (`stream.rs`, `dossiers.rs`, `chat.rs`); progress source in `tantra-agent` (medium)
**Split from**: gap `0045` item 4 (carried over from closed gap 0041)

## Done (option b)

`ResearchStepProgress` (`dossiers.rs`, wire frame `version: 1`) is published on
`AppState::research_progress` and delivered on the `/api/v2/stream` `research` channel, scoped to
the owner exactly like `forward_dossier` (ids filter by session id). The chat WebSocket forwards
`SessionEvent::ToolProgress` as `status: running` with the call id as `step`. Test:
`research_progress_is_owner_scoped_and_versioned` (`tests/stream.rs`).

## What's missing

- External MCP clients get no progress: `McpServer` has no progress callback and there is no
  `report_research_step` tool or `ResearchProgressSink` port in `tantra-agent-core` (**upstream**).
- Only `running` is emitted; `completed` / `failed` need `ToolFinished` mapping (small, runtime-only)
  or the upstream tool.

## How to close it

1. Map `SessionEvent::ToolFinished` to `completed` / `failed` in `chat.rs::publish_tool_progress`.
2. Upstream: add the `ResearchProgressSink` port + `report_research_step` tool; implement the sink in
   the runtime the way `RuntimeDossierSink` is, publishing to `AppState::research_progress`.
