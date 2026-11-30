# 0045 — `/api/v2/mcp` and research-dossier follow-ups

**Status**: open
**Area**: `tantra-runtime-api-rest` (`chat.rs`, `mcp_route.rs`, `dossiers.rs`, `stream.rs`) (medium)
**Plan**: 0014 Phase B (implemented; follows closed gap 0041); tantra-agent plan 0022

## What's missing

1. ~~**The MCP endpoint depends on chat.**~~ Done: `ToolRuntime` (`src/tool_runtime.rs`) holds the tool registry, `McpServer`, `McpSessions`, `SessionCallers` and the loop cell. `prepare_server` always builds it, and `ChatRuntime::from_config_with_tools` reuses it when an LLM is configured. `/api/v2/mcp` answers 503 `mcp_not_configured` only without a tool runtime. Original text: The `McpServer` is composed inside `ChatRuntime`, so `/api/v2/mcp` answers `chat_not_configured` (503) unless `tantra.jsonc` configures an LLM provider. External Claude/Gemini clients need no runtime LLM, but they still lose the endpoint.
2. **Agent-checked data refs are downgraded.** `publish_research_dossier` resolves `data_ref_ids` in the in-process MCP session. `RuntimeDossierSink` → `check_receipt` still lists them as "agent-process store, not visible to the runtime", so a verified dossier is stored as `partial_unavailable`. `DossierSinkPort` carries no attested-refs list.
3. ~~**Three MCP ports are not wired on the runtime `McpServer`.**~~ Done: `ToolRuntime::build_mcp` wires `RuntimeLibraryPort` and `RuntimeRunJobPort` (`src/mcp_ports.rs`, handlers called in-process) and `RuntimeStrategyLoopPort`. Run lookups are not caller-scoped; see gap 0048. Original text: No `with_library_port`, `with_run_job_port` or `with_loop_port` is set. The `tantra_library_*`, `run_backtest`/`get_backtest_run`/`optimize_strategy`/`get_sweep_job` and `strategy_loop_*`/`present_view` MCP tools therefore answer "not configured" on `/api/v2/mcp`. Chat keeps its own versions of the loop/present tools.
4. ~~**No `ResearchStepProgress` events.**~~ Split out to gap [0047](0047-research-step-progress-events.md) (2026-11-30). Original text: Carried over from gap 0041: nothing publishes per-stage progress to the `/api/v2/stream` `research` channel.
5. ~~**The router-level cross-caller test is missing.**~~ Done: `tests/mcp_route.rs::another_caller_cannot_use_or_delete_a_session` (two bearer tokens; foreign session → 404 `mcp_session_not_found`, no token → 401). Original text: `tests/mcp_route.rs` checks caller scoping on `McpSessions` directly. No test drives two authenticated tokens through `post_mcp`/`delete_mcp` to show the 404 mapping.
6. ~~**Sessions are pruned only on `initialize`.**~~ Done: `McpSessions::prune_idle(now, callers)` runs at the start of every `POST`/`DELETE /api/v2/mcp`. Original text: Idle MCP sessions are pruned only when a new session opens. That is bounded (1024 total, 16 per caller), but idle entries stay in `SessionCallers` until then.

## Why

B3 shipped the endpoint and the composition contract. Items 1–3 need wiring choices that the tantra-agent plan 0022 contract did not cover.

## How to close it

1. Build the tool registry and `McpServer` outside `ChatRuntime`, for example in a `ToolRuntime` that `ChatRuntime` borrows, and mount `/api/v2/mcp` whenever that runtime exists.
2. Let `publish_research_dossier` attest which refs it resolved. One way is an `attested_data_refs` argument on `DossierSinkPort::publish_dossier`, passed into `check_receipt` to move those refs from `unverifiable` to `checked` (this changes the tantra-agent port).
3. Implement the three ports in-process. The library port could use the `/studies/*` handlers, the run-job port `RunStore` and sweeps, and the loop port `RuntimeStrategyLoopPort`. Then wire them in `ChatRuntime`.
4. Moved to gap 0047.
5. Add the two-token router test, and run a periodic or on-touch prune.
