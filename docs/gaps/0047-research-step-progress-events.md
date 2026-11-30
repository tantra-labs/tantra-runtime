# 0047 — No per-step research progress on the `/api/v2/stream` `research` channel

**Status**: open
**Area**: `tantra-runtime-api-rest` (`stream.rs`, `dossiers.rs`); progress source in `tantra-agent` (medium)
**Split from**: gap `0045` item 4 (carried over from closed gap 0041)

## What's missing

The `research` channel publishes only `research_dossier_updated`, when a dossier is stored
(`dossiers.rs` sends a `DossierEvent` on `AppState::dossier_events`, and `stream.rs::forward_dossier`
emits it). Nothing reports the stages of a research turn as they happen (data gathered, model
fitted, receipt checked, and so on), so the UI shows no progress until the dossier lands.

No `ResearchStepProgress` type exists in code. It is named only in docs.

## Why

There is no producer of per-step progress:

- `tantra-agent-chat` has `SessionEvent::ToolProgress { turn, call_id, message, fraction }`
  (`event.rs`), raised by `ToolContext::report_progress`. The runtime does not consume it.
- `McpServer` has no progress callback, and there is no `report_research_step` tool.

Choosing the producer is a design decision, so it was split out of gap 0045 on 2026-11-30.

## How to close it

1. Define `ResearchStepProgress { owner, session_id, step, status, message, fraction }` as a
   versioned wire DTO, and emit it on the `research` channel, scoped to the owner like
   `forward_dossier`.
2. Pick the producer:
   - **(a) A `report_research_step` tool** behind a `ResearchProgressSink` port in
     `tantra-agent-core`, implemented by the runtime the way `RuntimeDossierSink` is. This works
     for chat turns and for external MCP clients.
   - **(b) Forward chat `SessionEvent::ToolProgress`** to the channel. This is runtime-only, and
     external MCP clients get no progress.
3. Test with a stream subscriber that sees owner-scoped progress frames, and no cross-caller leak.
