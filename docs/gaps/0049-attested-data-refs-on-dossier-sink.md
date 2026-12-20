# 0049 — Agent-checked data refs are downgraded when a dossier is stored

**Status**: open (blocked on a `DossierSinkPort` change in `tantra-agent-core`; `tantra-agent` gap 0027 closed 2026-12-08)
**Area**: `tantra-runtime-api-rest` (`dossiers.rs` `check_receipt` / `store_dossier`, `dossier_sink.rs`); `tantra-agent-core` `DossierSinkPort` (medium)
**Split from**: gap `0045` item 2 (2026-11-30)

## What's missing

`publish_research_dossier` (tantra-agent-mcp) resolves a receipt's `data_ref_ids` against the MCP
server's ref store, then calls `DossierSinkPort::publish_dossier`. `RuntimeDossierSink` →
`store_dossier` → `check_receipt` (`dossiers.rs`) lists every data ref as
`data_ref:{id} (agent-process store, not visible to the runtime)` in `unverifiable`. So a
`verified` receipt is stored as `partial_unavailable`. `DossierSinkPort` has no way to carry
the refs the agent checked.

## Why it is blocked

`tantra-agent` gap 0027 landed: refs are session-scoped and TTL-bound, and
`publish_research_dossier` resolves them with `resolve_in_session` (cross-session refs are
refused), so attestation is now safe to carry. But `DossierSinkPort::publish_dossier(session,
dossier)` still has no attested-refs parameter: the agent merges its own `agent_checked` list into
the returned `PublishedDossier` only after the sink has stored the dossier as partial. The trait
is upstream-owned.

## How to close it (after the upstream trait change)

1. Add `attested_data_refs: &[String]` to `DossierSinkPort::publish_dossier`. Update
   `RuntimeDossierSink` and the test sinks (`FakeSink`, `RecordingSink`).
2. Add an `attested` parameter to `store_dossier` and `check_receipt`, which are both `pub(crate)`.
   - Move an id from `unverifiable` to `checked` only if the receipt cites it in
     `data_ref_ids` and the publisher attested it.
   - `post_dossier` (REST) always passes an empty set. A REST body is client-supplied, so it can
     never self-attest.
   - Never read attestation from `ResearchDossier` / `VerificationReceipt` JSON.
3. Tests:
   - an MCP publish with attested refs (and no runs) stores `verified`;
   - attested ids not cited by the receipt are ignored;
   - `POST /research/dossiers` stays `partial_unavailable`;
   - receipts that cite runs stay partial until the receipt check compares the run owner (`RunManifest.owner`, closed gap 0018) to the dossier owner.
